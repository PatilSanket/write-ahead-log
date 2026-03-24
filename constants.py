"""
WAL constants, record format, and enums.
"""

import struct
from enum import IntEnum


# Record header: crc32(4) + length(4) + lsn(8) + type(1) = 17 bytes
HEADER_FORMAT = "!I I Q B"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

DEFAULT_SEGMENT_MAX_BYTES = 1 * 1024 * 1024  # 1 MB
SEGMENT_NAME_PATTERN = "wal_{:06d}.log"


class RecordType(IntEnum):
    DATA = 1
    CHECKPOINT = 2
    COMMIT = 3
