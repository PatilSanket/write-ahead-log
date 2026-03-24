"""
WALWriter — handles appending records to the active segment file.
"""

import os
import struct
import zlib

from constants import HEADER_SIZE, SEGMENT_NAME_PATTERN, RecordType


class WALWriter:
    """Serializes and appends records to a single segment file on disk."""

    def __init__(self, directory: str, segment_number: int):
        self._directory = directory
        self._segment_number = segment_number
        self._path = os.path.join(directory, SEGMENT_NAME_PATTERN.format(segment_number))
        self._file = open(self._path, "ab")
        self._size = os.path.getsize(self._path)

    @property
    def segment_number(self) -> int:
        return self._segment_number

    @property
    def size(self) -> int:
        return self._size

    def write(self, lsn: int, record_type: RecordType, data: bytes) -> None:
        """Serialize a record to disk and fsync for durability."""
        length = len(data)
        header_without_crc = struct.pack("!I Q B", length, lsn, int(record_type))
        crc = zlib.crc32(header_without_crc + data) & 0xFFFFFFFF
        record_bytes = struct.pack("!I", crc) + header_without_crc + data

        self._file.write(record_bytes)
        self._file.flush()
        os.fsync(self._file.fileno())
        self._size += len(record_bytes)

    def close(self) -> None:
        """Flush, fsync, and close the segment file."""
        if self._file and not self._file.closed:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()
