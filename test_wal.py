"""
Tests for the Write-Ahead Log implementation.

Covers: basic read/write, CRC corruption detection, segment rotation,
checkpoint-based recovery, crash simulation, thread safety, and commit markers.
"""

import os
import struct
import tempfile
import threading

import pytest

from constants import HEADER_SIZE, RecordType
from record import WALRecord
from reader import WALReader
from wal import WriteAheadLog


@pytest.fixture
def wal_dir(tmp_path):
    """Provide a clean temporary directory for each test."""
    return str(tmp_path / "wal")


# ─── 1. Basic Write / Read ───────────────────────────────────────────────────

class TestBasicWriteRead:
    def test_append_and_recover_records(self, wal_dir):
        """Write several records, close, re-open, and verify all are recovered."""
        wal = WriteAheadLog(wal_dir)
        payloads = [b"hello", b"world", b"foo bar baz"]
        lsns = [wal.append(p) for p in payloads]
        wal.close()

        # Re-open and recover (no checkpoint → all records returned)
        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == len(payloads)
        for rec, expected_payload, expected_lsn in zip(recovered, payloads, lsns):
            assert rec.data == expected_payload
            assert rec.lsn == expected_lsn
            assert rec.record_type == RecordType.DATA

    def test_lsns_are_monotonically_increasing(self, wal_dir):
        wal = WriteAheadLog(wal_dir)
        lsn1 = wal.append(b"a")
        lsn2 = wal.append(b"b")
        lsn3 = wal.append(b"c")
        wal.close()

        assert lsn1 < lsn2 < lsn3


# ─── 2. CRC Integrity ────────────────────────────────────────────────────────

class TestCRCIntegrity:
    def test_corrupted_record_is_detected(self, wal_dir):
        """Flip a byte in the segment file, reader should stop at corruption."""
        wal = WriteAheadLog(wal_dir)
        wal.append(b"record_one")
        wal.append(b"record_two")
        wal.close()

        # Corrupt a payload byte in the first record
        seg_files = sorted(
            f for f in os.listdir(wal_dir) if f.startswith("wal_")
        )
        seg_path = os.path.join(wal_dir, seg_files[0])
        with open(seg_path, "r+b") as f:
            # Jump past header into payload of first record and flip a byte
            f.seek(HEADER_SIZE)
            original = f.read(1)
            f.seek(HEADER_SIZE)
            f.write(bytes([original[0] ^ 0xFF]))

        # Reader should detect corruption and yield zero valid records
        reader = WALReader(seg_path)
        records = list(reader)
        assert len(records) == 0  # First record is corrupt, reader stops


# ─── 3. Segment Rotation ─────────────────────────────────────────────────────

class TestSegmentRotation:
    def test_rotation_creates_multiple_segments(self, wal_dir):
        """Write enough data to exceed segment size and trigger rotation."""
        small_max = 200  # Very small segment size for testing
        wal = WriteAheadLog(wal_dir, max_segment_bytes=small_max)

        # Each record is ~17 (header) + 50 (payload) = 67 bytes
        # 200 / 67 ≈ 2.98, so ~3 records per segment
        for i in range(10):
            wal.append(b"X" * 50)
        wal.close()

        seg_files = sorted(f for f in os.listdir(wal_dir) if f.startswith("wal_"))
        assert len(seg_files) > 1, f"Expected multiple segments, got {seg_files}"

    def test_all_records_recoverable_after_rotation(self, wal_dir):
        """All records should be recoverable even across multiple segments."""
        small_max = 200
        wal = WriteAheadLog(wal_dir, max_segment_bytes=small_max)

        payloads = [f"record_{i}".encode() for i in range(10)]
        for p in payloads:
            wal.append(p)
        wal.close()

        wal2 = WriteAheadLog(wal_dir, max_segment_bytes=small_max)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == len(payloads)
        for rec, expected in zip(recovered, payloads):
            assert rec.data == expected


# ─── 4. Checkpoint & Recovery ────────────────────────────────────────────────

class TestCheckpointRecovery:
    def test_recover_returns_only_post_checkpoint_records(self, wal_dir):
        """Records before the checkpoint should NOT appear in recovery."""
        wal = WriteAheadLog(wal_dir)
        wal.append(b"before_1")
        wal.append(b"before_2")
        wal.checkpoint()
        wal.append(b"after_1")
        wal.append(b"after_2")
        wal.close()

        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == 2
        assert recovered[0].data == b"after_1"
        assert recovered[1].data == b"after_2"

    def test_multiple_checkpoints_uses_last(self, wal_dir):
        """Only the most recent checkpoint matters."""
        wal = WriteAheadLog(wal_dir)
        wal.append(b"phase_1")
        wal.checkpoint()
        wal.append(b"phase_2")
        wal.checkpoint()
        wal.append(b"phase_3")
        wal.close()

        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == 1
        assert recovered[0].data == b"phase_3"


# ─── 5. Crash Simulation ─────────────────────────────────────────────────────

class TestCrashSimulation:
    def test_truncated_record_is_skipped(self, wal_dir):
        """Simulate a crash by writing a partial record at the end."""
        wal = WriteAheadLog(wal_dir)
        wal.append(b"valid_record")
        wal.close()

        # Append garbage (partial record) to the segment
        seg_files = sorted(f for f in os.listdir(wal_dir) if f.startswith("wal_"))
        seg_path = os.path.join(wal_dir, seg_files[0])
        with open(seg_path, "ab") as f:
            # Write a partial header (less than HEADER_SIZE)
            f.write(b"\x00" * (HEADER_SIZE - 3))

        # Recovery should still return the valid record
        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == 1
        assert recovered[0].data == b"valid_record"

    def test_truncated_payload_is_skipped(self, wal_dir):
        """Simulate crash mid-payload write."""
        wal = WriteAheadLog(wal_dir)
        wal.append(b"good_record")
        wal.close()

        seg_files = sorted(f for f in os.listdir(wal_dir) if f.startswith("wal_"))
        seg_path = os.path.join(wal_dir, seg_files[0])
        with open(seg_path, "ab") as f:
            # Write a valid-looking header but with a payload length we won't fulfil
            fake_header = struct.pack("!I I Q B", 0, 9999, 99, 1)
            f.write(fake_header)
            f.write(b"short")  # Only 5 bytes, not 9999

        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == 1
        assert recovered[0].data == b"good_record"


# ─── 6. Thread Safety ────────────────────────────────────────────────────────

class TestThreadSafety:
    def test_concurrent_appends(self, wal_dir):
        """Multiple threads append records concurrently; all should be present."""
        wal = WriteAheadLog(wal_dir)
        num_threads = 8
        records_per_thread = 50
        barrier = threading.Barrier(num_threads)

        def writer(thread_id: int):
            barrier.wait()  # Start all threads at roughly the same time
            for i in range(records_per_thread):
                wal.append(f"t{thread_id}_r{i}".encode())

        threads = [
            threading.Thread(target=writer, args=(t,))
            for t in range(num_threads)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        wal.close()

        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        expected_total = num_threads * records_per_thread
        assert len(recovered) == expected_total

        # Verify all LSNs are unique and contiguous
        lsns = sorted(r.lsn for r in recovered)
        assert lsns == list(range(1, expected_total + 1))


# ─── 7. Commit Markers ───────────────────────────────────────────────────────

class TestCommitMarkers:
    def test_commit_records_are_recoverable(self, wal_dir):
        """Commit markers show up in recovery with correct type."""
        wal = WriteAheadLog(wal_dir)
        wal.append(b"data_1")
        commit_lsn = wal.commit()
        wal.append(b"data_2")
        wal.close()

        wal2 = WriteAheadLog(wal_dir)
        recovered = wal2.recover()
        wal2.close()

        assert len(recovered) == 3
        assert recovered[0].record_type == RecordType.DATA
        assert recovered[1].record_type == RecordType.COMMIT
        assert recovered[1].lsn == commit_lsn
        assert recovered[2].record_type == RecordType.DATA
