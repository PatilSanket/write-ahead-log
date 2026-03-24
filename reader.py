"""
WALReader — reads and validates records from a segment file.
"""

import struct
import zlib
from typing import Iterator

from constants import HEADER_FORMAT, HEADER_SIZE, RecordType
from record import WALRecord


class WALReader:
    """Iterates over records in a segment file, validating CRC checksums."""

    def __init__(self, path: str):
        self._path = path

    def __iter__(self) -> Iterator[WALRecord]:
        """Yield valid records. Stop on EOF or corruption (truncated/bad CRC)."""
        with open(self._path, "rb") as f:
            while True:
                header_bytes = f.read(HEADER_SIZE)
                if len(header_bytes) == 0:
                    return  # Clean EOF
                if len(header_bytes) < HEADER_SIZE:
                    return  # Truncated header → partial write

                crc_stored, length, lsn, record_type_val = struct.unpack(
                    HEADER_FORMAT, header_bytes
                )

                payload = f.read(length)
                if len(payload) < length:
                    return  # Truncated payload → partial write

                # Verify CRC
                header_without_crc = struct.pack("!I Q B", length, lsn, record_type_val)
                crc_computed = zlib.crc32(header_without_crc + payload) & 0xFFFFFFFF
                if crc_computed != crc_stored:
                    return  # Corruption detected

                try:
                    rtype = RecordType(record_type_val)
                except ValueError:
                    return

                yield WALRecord(lsn=lsn, record_type=rtype, data=payload)
