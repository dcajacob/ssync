"""Optional systematic packet-level Forward Error Correction (erasure coding).

Operates on UDP chunk payloads with zero third-party runtime dependencies
(Python 3.9+). Original DATA frames are never modified; FEC parity packets
are sent separately so receivers without FEC support can ignore them cleanly.

Supported schemes:
- ``none``: FEC disabled (default).
- ``xor:<k>`` (preset ``xor`` = ``xor:16``): single-parity XOR over ``k`` chunks.
- ``rs:<k>+<m>``: systematic Cauchy Reed-Solomon over GF(2^8) (k + m <= 255),
  with presets ``light`` (32+4), ``medium`` (32+8), ``heavy`` (16+8), and
  ``extreme`` (16+16).
"""

from __future__ import annotations

import struct
from enum import IntEnum
from typing import Final

from .compat import slotted_dataclass

_GF_POLY: Final[int] = 0x11D
_FEC_META_STRUCT: Final[struct.Struct] = struct.Struct("!BBBB")


class FecScheme(IntEnum):
    NONE = 0
    RS_GF256 = 1
    XOR = 2


@slotted_dataclass(frozen=True)
class FecSpec:
    scheme: FecScheme = FecScheme.NONE
    data_shards: int = 0
    parity_shards: int = 0

    def __post_init__(self) -> None:
        if self.scheme == FecScheme.NONE:
            if self.data_shards != 0 or self.parity_shards != 0:
                raise ValueError("FecScheme.NONE requires data_shards=0 and parity_shards=0")
            return
        if self.scheme == FecScheme.XOR:
            if not 1 <= self.data_shards <= 255:
                raise ValueError("XOR data_shards must be between 1 and 255")
            if self.parity_shards != 1:
                raise ValueError("XOR parity_shards must be 1")
            return
        if self.scheme == FecScheme.RS_GF256:
            if not 1 <= self.data_shards <= 254:
                raise ValueError("RS data_shards must be between 1 and 254")
            if not 1 <= self.parity_shards <= 255 - self.data_shards:
                raise ValueError(
                    f"RS parity_shards must be between 1 and {255 - self.data_shards} "
                    f"for data_shards={self.data_shards}"
                )
            return
        raise ValueError(f"Unsupported FEC scheme: {self.scheme!r}")

    @property
    def enabled(self) -> bool:
        return self.scheme != FecScheme.NONE

    @property
    def name(self) -> str:
        if self.scheme == FecScheme.NONE:
            return "none"
        if self.scheme == FecScheme.XOR:
            return f"xor:{self.data_shards}"
        return f"rs:{self.data_shards}+{self.parity_shards}"

    def parity_indices_for_pass(self, block_k: int, pass_index: int = 0) -> list[int]:
        """Parity indices to emit for one block on ``pass_index`` (0-based).

        For RS_GF256, subsequent passes advance through distinct Cauchy rows
        (incremental redundancy) up to ``256 - block_k`` unique parity packets
        before wrapping.
        """
        if not self.enabled or block_k <= 0:
            return []
        if self.scheme == FecScheme.XOR:
            return [0]
        max_unique = 256 - block_k
        count = min(self.parity_shards, max_unique)
        base = (max(0, pass_index) * count) % max_unique
        return [(base + offset) % max_unique for offset in range(count)]


FEC_NONE: Final[FecSpec] = FecSpec(FecScheme.NONE, 0, 0)

FEC_PRESETS: Final[dict[str, FecSpec]] = {
    "none": FEC_NONE,
    "xor": FecSpec(FecScheme.XOR, 16, 1),
    "light": FecSpec(FecScheme.RS_GF256, 32, 4),
    "medium": FecSpec(FecScheme.RS_GF256, 32, 8),
    "heavy": FecSpec(FecScheme.RS_GF256, 16, 8),
    "extreme": FecSpec(FecScheme.RS_GF256, 16, 16),
}

FEC_PRESET_LABELS: Final[tuple[tuple[str, str], ...]] = (
    ("none", "Off (none)"),
    ("xor", "XOR 16+1 (6% overhead)"),
    ("light", "RS Light 32+4 (12.5%)"),
    ("medium", "RS Medium 32+8 (25%)"),
    ("heavy", "RS Heavy 16+8 (50%)"),
    ("extreme", "RS Extreme 16+16 (100%)"),
)


def parse_fec_spec(value: object) -> FecSpec:
    """Parse a preset name (none, xor, light, medium, heavy, extreme) or rs:K+M / xor:K."""
    if isinstance(value, FecSpec):
        return value
    if value is None:
        return FEC_NONE
    if not isinstance(value, str):
        raise ValueError("fec must be a string (none, xor, light, medium, heavy, extreme, rs:K+M)")
    text = value.strip().lower()
    if not text or text == "off":
        return FEC_NONE
    if text in FEC_PRESETS:
        return FEC_PRESETS[text]
    if text.startswith("rs:"):
        body = text[3:]
        left, sep, right = body.partition("+")
        if not sep or not left.isdecimal() or not right.isdecimal():
            raise ValueError(f"Invalid RS FEC spec {value!r}; expected rs:K+M (e.g. rs:32+8)")
        return FecSpec(FecScheme.RS_GF256, int(left), int(right))
    if text.startswith("xor:"):
        body = text[4:]
        left, sep, right = body.partition("+")
        if not left.isdecimal() or (sep and right != "1"):
            raise ValueError(f"Invalid XOR FEC spec {value!r}; expected xor:K (e.g. xor:16)")
        return FecSpec(FecScheme.XOR, int(left), 1)
    choices = ", ".join(FEC_PRESETS)
    raise ValueError(f"Invalid fec {value!r}; expected one of {choices}, rs:K+M, or xor:K")


def encode_fec_metadata(spec: FecSpec) -> bytes:
    return _FEC_META_STRUCT.pack(int(spec.scheme), spec.data_shards, spec.parity_shards, 0)


def decode_fec_metadata(raw: bytes) -> FecSpec:
    if len(raw) != _FEC_META_STRUCT.size:
        raise ValueError("Invalid FEC metadata length")
    scheme_raw, k, m, _reserved = _FEC_META_STRUCT.unpack(raw)
    try:
        scheme = FecScheme(scheme_raw)
    except ValueError:
        raise ValueError(f"Unknown FEC scheme: {scheme_raw}") from None
    return FecSpec(scheme, k, m)


# --- GF(2^8) tables (built lazily on first RS encode/decode) ---

_GF_EXP: tuple[int, ...] = ()
_GF_LOG: tuple[int, ...] = ()
_GF_INV: tuple[int, ...] = ()
_MUL_TABLES: tuple[bytes, ...] = ()


def _ensure_gf256() -> tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], tuple[bytes, ...]]:
    global _GF_EXP, _GF_LOG, _GF_INV, _MUL_TABLES
    if _MUL_TABLES:
        return _GF_EXP, _GF_LOG, _GF_INV, _MUL_TABLES
    exp = [0] * 510
    log = [0] * 256
    val = 1
    for i in range(255):
        exp[i] = val
        log[val] = i
        val <<= 1
        if val & 0x100:
            val ^= _GF_POLY
    for i in range(255, 510):
        exp[i] = exp[i - 255]
    inv = [0] * 256
    for x in range(1, 256):
        inv[x] = exp[255 - log[x]]
    tables: list[bytes] = [bytes(256)]
    for coeff in range(1, 256):
        log_c = log[coeff]
        row = bytearray(256)
        for x in range(1, 256):
            row[x] = exp[log_c + log[x]]
        tables.append(bytes(row))
    _GF_EXP = tuple(exp)
    _GF_LOG = tuple(log)
    _GF_INV = tuple(inv)
    _MUL_TABLES = tuple(tables)
    return _GF_EXP, _GF_LOG, _GF_INV, _MUL_TABLES


def _gf_mul(a: int, b: int, exp: tuple[int, ...], log: tuple[int, ...]) -> int:
    if a == 0 or b == 0:
        return 0
    return exp[log[a] + log[b]]


def _cauchy_coeff(block_k: int, parity_index: int, data_index: int, inv: tuple[int, ...]) -> int:
    # x_j = j for 0 <= j < block_k; y_r = block_k + r for 0 <= r < 256 - block_k.
    # All x_j and y_r are pairwise distinct elements of GF(2^8), so y_r ^ x_j != 0.
    return inv[(block_k + parity_index) ^ data_index]


def _pad_chunk(chunk: bytes, chunk_size: int) -> bytes:
    if len(chunk) == chunk_size:
        return chunk
    if len(chunk) > chunk_size:
        raise ValueError(f"Chunk length {len(chunk)} exceeds chunk_size {chunk_size}")
    return chunk + bytes(chunk_size - len(chunk))


def _invert_gf256(matrix: list[list[int]]) -> list[list[int]]:
    exp, log, inv, _ = _ensure_gf256()
    n = len(matrix)
    aug = [
        row[:] + [1 if i == j else 0 for j in range(n)]
        for i, row in enumerate(matrix)
    ]
    for col in range(n):
        pivot = -1
        for r in range(col, n):
            if aug[r][col] != 0:
                pivot = r
                break
        if pivot < 0:
            raise ValueError("Singular FEC decoding matrix")
        if pivot != col:
            aug[col], aug[pivot] = aug[pivot], aug[col]
        inv_pivot = inv[aug[col][col]]
        if inv_pivot != 1:
            row_c = aug[col]
            for j in range(col, 2 * n):
                row_c[j] = _gf_mul(row_c[j], inv_pivot, exp, log)
        row_c = aug[col]
        for r in range(n):
            if r == col:
                continue
            factor = aug[r][col]
            if factor != 0:
                row_r = aug[r]
                for j in range(col, 2 * n):
                    row_r[j] ^= _gf_mul(factor, row_c[j], exp, log)
    return [row[n:] for row in aug]


def encode_parity(
    scheme: FecScheme,
    data_chunks: list[bytes],
    parity_index: int,
    chunk_size: int,
) -> bytes:
    """Compute one parity packet of length ``chunk_size`` for ``data_chunks``."""
    block_k = len(data_chunks)
    if block_k == 0 or chunk_size <= 0:
        raise ValueError("FEC block must have positive block_k and chunk_size")
    if scheme == FecScheme.XOR:
        if parity_index != 0:
            raise ValueError("XOR scheme only supports parity_index=0")
        acc = 0
        for chunk in data_chunks:
            acc ^= int.from_bytes(_pad_chunk(chunk, chunk_size), "little")
        return acc.to_bytes(chunk_size, "little")
    if scheme == FecScheme.RS_GF256:
        if not 0 <= parity_index < 256 - block_k:
            raise ValueError(
                f"RS parity_index {parity_index} out of range for block_k={block_k}"
            )
        _, _, inv, tables = _ensure_gf256()
        acc = 0
        for j, chunk in enumerate(data_chunks):
            coeff = _cauchy_coeff(block_k, parity_index, j, inv)
            padded = _pad_chunk(chunk, chunk_size)
            scaled = padded if coeff == 1 else padded.translate(tables[coeff])
            acc ^= int.from_bytes(scaled, "little")
        return acc.to_bytes(chunk_size, "little")
    raise ValueError(f"Unsupported FEC scheme for encoding: {scheme!r}")


def decode_block(
    scheme: FecScheme,
    block_k: int,
    chunk_size: int,
    received_data: dict[int, bytes],
    received_parity: dict[int, bytes],
) -> dict[int, bytes]:
    """Recover missing data chunks in a block if enough parity packets exist.

    Returns a mapping ``{offset_in_block: recovered_padded_bytes}``.
    Returns ``{}`` if no chunks are missing or if there are not enough parity
    packets to recover the missing chunks.
    """
    missing = [j for j in range(block_k) if j not in received_data]
    if not missing or len(received_parity) < len(missing):
        return {}
    if scheme == FecScheme.XOR:
        if len(missing) != 1 or 0 not in received_parity:
            return {}
        acc = int.from_bytes(received_parity[0], "little")
        for j, chunk in received_data.items():
            if 0 <= j < block_k:
                acc ^= int.from_bytes(_pad_chunk(chunk, chunk_size), "little")
        return {missing[0]: acc.to_bytes(chunk_size, "little")}
    if scheme == FecScheme.RS_GF256:
        _, _, inv, tables = _ensure_gf256()
        r_count = len(missing)
        chosen_parities = sorted(
            p for p in received_parity if 0 <= p < 256 - block_k
        )[:r_count]
        if len(chosen_parities) < r_count:
            return {}
        # Build r_count x r_count Cauchy submatrix for the missing columns.
        submatrix = [
            [_cauchy_coeff(block_k, p_idx, m_col, inv) for m_col in missing]
            for p_idx in chosen_parities
        ]
        inv_sub = _invert_gf256(submatrix)
        # Subtract known data chunks from each selected parity packet.
        padded_known = {
            j: _pad_chunk(chunk, chunk_size)
            for j, chunk in received_data.items()
            if 0 <= j < block_k
        }
        rhs: list[bytes] = []
        for p_idx in chosen_parities:
            acc = int.from_bytes(received_parity[p_idx], "little")
            for j, known_bytes in padded_known.items():
                coeff = _cauchy_coeff(block_k, p_idx, j, inv)
                scaled = known_bytes if coeff == 1 else known_bytes.translate(tables[coeff])
                acc ^= int.from_bytes(scaled, "little")
            rhs.append(acc.to_bytes(chunk_size, "little"))
        # Multiply inv_sub * rhs to recover each missing chunk.
        recovered: dict[int, bytes] = {}
        for row_idx, m_col in enumerate(missing):
            acc = 0
            inv_row = inv_sub[row_idx]
            for col_idx, coeff in enumerate(inv_row):
                if coeff == 0:
                    continue
                vec = rhs[col_idx]
                scaled = vec if coeff == 1 else vec.translate(tables[coeff])
                acc ^= int.from_bytes(scaled, "little")
            recovered[m_col] = acc.to_bytes(chunk_size, "little")
        return recovered
    raise ValueError(f"Unsupported FEC scheme for decoding: {scheme!r}")
