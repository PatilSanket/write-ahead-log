"""
WALRecord — represents a single log record.
"""

from dataclasses import dataclass

from constants import RecordType


@dataclass
class WALRecord:
    """Represents a single log record with LSN, type, and payload."""
    lsn: int
    record_type: RecordType
    data: bytes
