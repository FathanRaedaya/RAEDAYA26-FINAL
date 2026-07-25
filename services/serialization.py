"""Packed-binary chromosome codec for inter-service transfer over gRPC.
256 bits pack to 32 bytes."""

from __future__ import annotations

import numpy as np


def pack_chromosome(genome: np.ndarray) -> bytes:
    """Pack a binary genome into bytes, MSB-first."""
    return np.packbits(genome.astype(np.uint8)).tobytes()


def unpack_chromosome(data: bytes, length: int) -> np.ndarray:
    """Unpack bytes back into a binary genome of ``length`` bits."""
    bits = np.unpackbits(np.frombuffer(data, dtype=np.uint8), count=length)
    return bits.astype(np.int8)
