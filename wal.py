"""
WriteAheadLog — top-level WAL API.

Provides append, commit, checkpoint, and recovery operations
with segment rotation and thread safety.
"""

import glob
import os
import struct
import threading
from typing import List, Optional

from constants import DEFAULT_SEGMENT_MAX_BYTES, RecordType
from record import WALRecord
from reader import WALReader
from writer import WALWriter


class WriteAheadLog:
    """
    Top-level WAL API.

    Usage:
        wal = WriteAheadLog("/path/to/wal/dir")
        lsn = wal.append(b"some data")
        wal.commit()
        wal.checkpoint()

        # After crash — re-open on same directory:
        wal2 = WriteAheadLog("/path/to/wal/dir")
        records = wal2.recover()
    """

    def __init__(self, directory: str, max_segment_bytes: int = DEFAULT_SEGMENT_MAX_BYTES):
        self._directory = directory
        self._max_segment_bytes = max_segment_bytes
        self._lock = threading.Lock()

        os.makedirs(directory, exist_ok=True)

        # Discover existing state
        self._next_lsn: int = 1
        self._checkpoint_lsn: int = 0  # 0 means no checkpoint yet
        self._writer: Optional[WALWriter] = None

        self._recover_state()

    # ── Public API ────────────────────────────────────────────────────────

    def append(self, data: bytes) -> int:
        """Append a DATA record. Returns the assigned LSN."""
        with self._lock:
            lsn = self._next_lsn
            self._next_lsn += 1
            self._ensure_writer()
            self._writer.write(lsn, RecordType.DATA, data)
            self._maybe_rotate()
            return lsn

    def commit(self) -> int:
        """Write a COMMIT marker record. Returns the assigned LSN."""
        with self._lock:
            lsn = self._next_lsn
            self._next_lsn += 1
            self._ensure_writer()
            self._writer.write(lsn, RecordType.COMMIT, b"")
            self._maybe_rotate()
            return lsn

    def checkpoint(self) -> int:
        """
        Write a CHECKPOINT record and remember the checkpoint LSN.
        Returns the checkpoint LSN.
        """
        with self._lock:
            lsn = self._next_lsn
            self._next_lsn += 1
            self._ensure_writer()
            payload = struct.pack("!Q", lsn)
            self._writer.write(lsn, RecordType.CHECKPOINT, payload)
            self._checkpoint_lsn = lsn
            self._maybe_rotate()
            return lsn

    def recover(self) -> List[WALRecord]:
        """
        Replay all records AFTER the last checkpoint.
        Returns the list of recovered records (DATA and COMMIT only).
        """
        all_records: List[WALRecord] = []
        checkpoint_lsn = 0

        for path in self._sorted_segment_paths():
            reader = WALReader(path)
            for record in reader:
                if record.record_type == RecordType.CHECKPOINT:
                    checkpoint_lsn = record.lsn
                all_records.append(record)

        # Filter: only records after the last checkpoint
        recovered = [
            r for r in all_records
            if r.lsn > checkpoint_lsn and r.record_type != RecordType.CHECKPOINT
        ]
        return recovered

    def close(self) -> None:
        """Flush and close the active segment."""
        with self._lock:
            if self._writer:
                self._writer.close()
                self._writer = None

    # ── Internal Helpers ──────────────────────────────────────────────────

    def _recover_state(self) -> None:
        """Scan existing segments to restore next_lsn and checkpoint_lsn."""
        max_lsn = 0
        for path in self._sorted_segment_paths():
            reader = WALReader(path)
            for record in reader:
                if record.lsn > max_lsn:
                    max_lsn = record.lsn
                if record.record_type == RecordType.CHECKPOINT:
                    self._checkpoint_lsn = record.lsn

        if max_lsn > 0:
            self._next_lsn = max_lsn + 1

    def _sorted_segment_paths(self) -> List[str]:
        """Return segment file paths sorted by segment number."""
        pattern = os.path.join(self._directory, "wal_*.log")
        return sorted(glob.glob(pattern))

    def _ensure_writer(self) -> None:
        """Create a writer for the first/next segment if none exists."""
        if self._writer is None:
            existing = self._sorted_segment_paths()
            if existing:
                last = os.path.basename(existing[-1])
                seg_num = int(last.replace("wal_", "").replace(".log", ""))
                if os.path.getsize(existing[-1]) >= self._max_segment_bytes:
                    seg_num += 1
            else:
                seg_num = 1
            self._writer = WALWriter(self._directory, seg_num)

    def _maybe_rotate(self) -> None:
        """Rotate to a new segment if the current one exceeds max size."""
        if self._writer and self._writer.size >= self._max_segment_bytes:
            self._writer.close()
            new_seg = self._writer.segment_number + 1
            self._writer = WALWriter(self._directory, new_seg)
