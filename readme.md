Design and implementation of Write-Ahead Log (WAL)

A Write-Ahead Log is a foundational component in databases and distributed systems. Before any mutation is applied to the actual data store, it is first durably written to an append-only log on disk. This ensures that if the process crashes, we can replay the log to recover uncommitted changes.

Implementation should support the following:

Append — Write an arbitrary byte payload as a new record to the log. Each record must be assigned a monotonically increasing Log Sequence Number (LSN). Returns the LSN.

Durability — Records must be flushed to disk (fsync) so they survive process crashes. Each record should include a CRC32 checksum so corruption can be detected on read.

Segment Rotation — The log should be split into fixed-size segment files (e.g., 1 MB each). When the active segment exceeds the size threshold, a new segment file is created. Segments are named sequentially: wal_000001.log, wal_000002.log, etc.

Checkpoint — Provide a checkpoint() method that writes a special checkpoint record to the log and remembers the checkpoint LSN. This marks a "safe point" — all data before this point has been persisted to the main data store.

Recovery — Provide a recover() method that, after a simulated crash (re-instantiating the WAL object on the same directory), replays all records after the last checkpoint. It should gracefully handle truncated/corrupted trailing records (partial writes from a crash).

Thread Safety — Multiple threads should be able to append records concurrently without data races.

Constraints:

Use only Python standard library (no external packages).
Design a binary record format to demonstrate systems-level thinking.
Write unit tests that cover: basic read/write, CRC corruption detection, segment rotation, recovery after checkpoint, and crash simulation (truncated record).

---

## Follow-Up Discussion

### 1. You `fsync` every record. What's the performance impact? How would you batch writes in production?

Calling `fsync` after every single record is the safest approach — it guarantees that each record is durable the moment `append()` returns — but it's extremely expensive. Each `fsync` forces the OS to flush dirty pages from the page cache to the physical disk, which on a spinning disk can take ~5–10ms (limiting throughput to ~100–200 writes/sec).

**Production approach — Group Commit (Write Batching):**

Instead of fsyncing per record, buffer multiple records in memory and flush them together on a timer or when the buffer reaches a threshold:

```
┌─────────────────────────────────────────────┐
│              In-Memory Buffer               │
│  [Record A] [Record B] [Record C] [Record D]│
└──────────────────┬──────────────────────────┘
                   │  flush every N records
                   │  or every T milliseconds
                   ▼
            ┌─────────────┐
            │  fsync once │
            └─────────────┘
```

- Callers to `append()` block on a condition variable until their batch is fsynced.
- One "leader" thread performs the actual `write + fsync` for the whole batch.
- This amortizes the cost of one fsync across many records (e.g., 1000 records per fsync → 100K–200K records/sec).
- Trade-off: A crash loses all records in the current unflushed batch. The durability window is bounded by the flush interval (e.g., 10ms).

PostgreSQL, MySQL (InnoDB), and etcd all use group commit in their WAL implementations.

---

### 2. Segments before the checkpoint are no longer needed. How would you garbage-collect old segments?

Once a checkpoint is written, all records before it have been persisted to the main data store, so those segments are safe to delete. A simple approach:

```python
def purge_old_segments(self):
    """Delete segment files that contain only pre-checkpoint records."""
    for path in self._sorted_segment_paths():
        reader = WALReader(path)
        max_lsn_in_segment = 0
        for record in reader:
            max_lsn_in_segment = max(max_lsn_in_segment, record.lsn)
        
        # If every record in this segment is ≤ checkpoint LSN, it's safe to delete
        if max_lsn_in_segment <= self._checkpoint_lsn and max_lsn_in_segment > 0:
            os.remove(path)
```

**Production considerations:**
- **Don't delete the active segment** — only purge fully rotated (closed) segments.
- **Retention policy** — Some systems keep old segments for a configurable duration (e.g., 7 days) even after checkpoint, for point-in-time recovery or debugging.
- **Archival** — Before deleting, old segments can be archived to object storage (S3 / GCS) for disaster recovery — this is how PostgreSQL's WAL archiving and continuous backup work.
- **Background thread** — Purging should run asynchronously to avoid blocking writes.

---

### 3. Your lock serializes all writes. How would you support higher write throughput?

The current `threading.Lock()` means only one thread can append at a time. Strategies to increase throughput:

**a) Group Commit (as above):**
Multiple threads submit records concurrently, but a single leader batches them into one `write + fsync` call. This is the most practical improvement.

**b) Lock-Free Ring Buffer:**
Use a pre-allocated ring buffer in shared memory. Writers atomically claim a slot using `CAS` (compare-and-swap) on a write cursor, write their record into the slot, then a background flusher drains the buffer to disk.

```
Writer 1 ──┐
Writer 2 ──┤──▶ [Ring Buffer] ──▶ Flusher Thread ──▶ Disk
Writer 3 ──┘
```

**c) Per-Thread Buffers + Merge:**
Each thread writes to a thread-local buffer. A dedicated merge thread periodically collects and writes all buffers to disk in LSN order. This avoids contention entirely but adds complexity for LSN assignment.

**d) Multiple WAL Partitions:**
Shard the WAL by key range or hash. Each partition has its own lock and segment files. This is how systems like Kafka (partitions) and CockroachDB (Raft groups) scale writes.

---

### 4. How would you stream WAL records to a replica for replication?

This is the core idea behind **Change Data Capture (CDC)** and **log-based replication**:

**Approach — WAL Tailing:**

1. **Replica connects** to the primary and sends its last-consumed LSN.
2. **Primary opens a `WALReader`** starting from that LSN and streams records over a TCP/gRPC connection.
3. **Replica applies** each record to its local data store and acknowledges the LSN.
4. **Tail mode** — When the reader reaches EOF on the current segment, it watches for new data using `inotify` (Linux) or polls periodically, streaming new records as they're written.

**Production examples:**
- **PostgreSQL** — Streaming replication reads the WAL and ships it to replicas over a replication protocol.
- **MySQL** — Binlog replication works the same way (the binlog *is* the WAL).
- **Debezium** — An open-source CDC tool that tails database WALs and publishes change events to Kafka.

**Key considerations:**
- **Acknowledgement** — Synchronous replication waits for replica ACK before committing (stronger consistency, higher latency). Asynchronous replication commits immediately (lower latency, risk of data loss on primary failure).
- **Replica lag** — Monitor the LSN gap between primary and replica.

---

### 5. If two writers append concurrently, how do you guarantee total LSN ordering across a distributed system?

In a single-node WAL (like our implementation), the `threading.Lock` trivially guarantees total LSN ordering — only one thread increments the counter at a time.

In a **distributed system** with multiple nodes each having their own WAL, total ordering is harder:

**a) Centralized Sequencer:**
A single node (or service) assigns globally unique, monotonically increasing LSNs. All writers request an LSN from the sequencer before appending.
- **Pro:** Simple, guarantees total order.
- **Con:** The sequencer is a bottleneck and single point of failure.
- **Example:** Google Spanner's TrueTime API provides globally consistent timestamps using atomic clocks + GPS.

**b) Lamport / Vector Clocks:**
Each node maintains a logical clock. On every event, increment the clock. On message receipt, take the max of local and received clock + 1. This gives a **partial order** (causal ordering), not a total order.

**c) Hybrid Logical Clocks (HLC):**
Combine physical timestamps with a logical counter to provide causally consistent ordering without dedicated hardware. Used by CockroachDB.

**d) Consensus Protocol (Raft / Paxos):**
Replicate the WAL itself through a consensus protocol. The leader assigns LSNs, and a record is considered committed only when a majority of replicas acknowledge it. This gives total ordering within each Raft group.
- **Example:** etcd uses Raft. Each entry in the Raft log *is* a WAL record with a globally agreed-upon index.

The fundamental trade-off is **CAP theorem**: you can't have strong consistency (total ordering) and full availability during network partitions. Most systems choose one of the above strategies based on their consistency requirements.