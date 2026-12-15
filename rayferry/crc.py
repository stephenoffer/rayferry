"""CRC32C of a concatenation from the CRCs of its pieces (zlib's crc32_combine, Castagnoli)."""

from __future__ import annotations

_POLY = 0x82F63B78  # CRC32C, reflected


def _times(mat: list[int], vec: int) -> int:
    out, i = 0, 0
    while vec:
        if vec & 1:
            out ^= mat[i]
        vec >>= 1
        i += 1
    return out


def _square(mat: list[int]) -> list[int]:
    return [_times(mat, row) for row in mat]


def _zero_operators() -> list[list[int]]:
    """GF(2) operators that append 2**k zero bytes to a CRC register, for k = 0..63."""
    op = [_POLY] + [1 << n for n in range(31)]  # one zero bit
    for _ in range(3):
        op = _square(op)  # 2, 4, then 8 bits
    ops = []
    for _ in range(64):
        ops.append(op)
        op = _square(op)
    return ops


_ZEROS = _zero_operators()


def crc32c_combine(crc1: int, crc2: int, len2: int) -> int:
    """CRC32C of A + B given crc1 = CRC32C(A), crc2 = CRC32C(B) and len2 = len(B)."""
    k = 0
    while len2:
        if len2 & 1:
            crc1 = _times(_ZEROS[k], crc1)
        len2 >>= 1
        k += 1
    return crc1 ^ crc2
