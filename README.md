# KV Engine

Console-based Key-Value storage engine implemented in Go.

The system implements a complete LSM-based storage engine featuring WAL, Memtable, SSTable structures, compaction strategies, caching layers, backup mechanisms, and probabilistic data structures.

---

## 📒 System Overview

KV Engine is a Log-Structured Merge (LSM) Tree based storage engine designed to provide high write throughput, crash safety, and efficient range queries while maintaining strict control over disk I/O and memory usage.

At a high level, the system separates concerns into distinct layers:

1. **Durability Layer (WAL)** – Guarantees crash recovery and write durability using an append-only, segmented Write-Ahead Log. Every mutation is first persisted to disk before being acknowledged.
2. **In-Memory Layer (Memtable)** – Maintains recent writes in memory for fast access and ordered flushing.
3. **Persistent Layer (SSTables organized as LSM Tree)** – Stores immutable, sorted disk structures optimized for sequential writes and efficient reads.
4. **Caching Layer (Key Cache + Block Cache)** – Reduces disk access by caching hot records and frequently accessed disk blocks.
5. **Compaction Layer** – Maintains read efficiency and removes obsolete or expired data by merging SSTables across levels.

### 🔹 Storage Model

Keys are strings, while values are arbitrary byte arrays. Internally, records may include metadata such as timestamps, tombstone markers, and optional TTL information. Expired or deleted entries are resolved during reads and physically removed during compaction.

All disk-resident structures are immutable once written. Mutations create new data files instead of modifying existing ones. This immutability simplifies concurrency, recovery, and consistency guarantees.

### 🔹 Write Flow

The write path follows a strict order:

1. The operation is serialized and appended to the WAL.
2. CRC validation ensures record integrity.
3. After WAL confirmation, the record is inserted into the active Memtable.
4. When the Memtable reaches its configured threshold, it is frozen (read-only) and flushed to disk as a new SSTable.
5. The LSM tree checks whether compaction conditions are satisfied.

This approach ensures:

* No acknowledged write is lost (WAL durability).
* Sequential disk writes only (no random write amplification).
* Eventual consolidation via compaction.

### 🔹 Read Flow (Performance Optimization)

The read path is optimized to minimize disk access and unnecessary file scans:

1. Key-level LRU Cache lookup.
2. Active and read-only Memtable lookup.
3. SSTable traversal by LSM level.
4. Bloom Filter check to probabilistically eliminate non-matching tables.
5. Summary check to narrow index search range.
6. Index lookup to retrieve data block offset.
7. Block Manager read (through Block Cache).

This layered filtering significantly reduces I/O overhead and ensures logarithmic-level lookup behavior across disk structures.

### 🔹 LSM Tree Organization

SSTables are organized into multiple levels. Each level has constraints depending on the compaction strategy:

* **Size-tiered compaction** groups similarly sized tables and merges them.
* **Leveled compaction** maintains non-overlapping key ranges per level.

Compaction:

* Eliminates overwritten keys and tombstones.
* Removes expired TTL entries.
* Merges probabilistic structure operations via merge operators.
* Preserves sorted order.

### 🔹 Disk Access Model

All file access is abstracted through the Block Manager. The disk is segmented into fixed-size pages. Logical blocks (multiples of page size) are the smallest unit of I/O.

Properties:

* No direct file reads or writes outside Block Manager.
* Block Cache (LRU) reduces repeated disk access.
* Configurable block size (4KB / 8KB / 16KB).

This ensures deterministic I/O behavior and alignment with storage constraints.

### 🔹 Data Integrity and Validation

* WAL records include CRC for corruption detection.
* SSTables include Merkle Trees for structural validation.
* Error handling is centralized through `EngineError` with strict error codes.

### 🔹 Concurrency and Isolation

Immutability of SSTables and append-only WAL semantics reduce synchronization complexity. The Memtable serves as the only mutable structure at runtime. Flush and compaction processes operate on immutable snapshots, ensuring safe background execution.

### 🔹 Extensibility

The architecture cleanly separates:

* Storage logic
* Compaction algorithms
* Probabilistic data structures
* Rate limiting
* Backup strategies

This modular design enables independent evolution of components without violating core storage guarantees.

---

## 🧱 Project Architecture

```
kv-engine/
├── cmd/kv/                 # CLI entrypoint
├── internal/
│   ├── engine/             # Read/Write path orchestration
│   ├── wal/                # Write-Ahead Log (segmented)
│   ├── memtable/           # HashMap / SkipList / B-Tree
│   ├── sstable/            # Data, Index, Summary, Bloom, Merkle
│   ├── lsm/                # LSM tree and compaction
│   ├── cache/              # LRU cache
│   ├── block/              # Block manager + block cache
│   ├── backup/             # Snapshot, Checkpoint, Backup
│   ├── rate/               # Token Bucket rate limiter
│   ├── scan/               # Prefix/Range scan and iterators
│   ├── probabilistic/      # Bloom, CMS, HLL, SimHash
│   └── config/             # External configuration
├── pkg/types/              # Record, Entry, Error model
└── data/                   # WAL, SSTables, Backups
```

---

## ⚙️ Core Operations

* `PUT(key, value)`
* `GET(key)`
* `DELETE(key)`

---

## 🔧 System Components

### 1. WAL (Write-Ahead Log)

* Segmented log structure
* CRC-based integrity validation
* Record fragmentation support
* Fixed segment size in blocks
* Sequential record-by-record reading

Segments are not deleted until data is safely persisted to SSTables.

---

### 2. Memtable

Supported implementations:

* HashMap
* SkipList
* B-Tree

The system supports multiple Memtable instances:

* N-1 read-only tables
* 1 read-write table

Flush occurs when all configured Memtables are filled.

On startup, Memtable is reconstructed from WAL.

---

### 3. SSTable

Each SSTable contains:

* Data blocks
* Bloom Filter
* Index
* Summary
* Metadata (Merkle Tree)

Key characteristics:

* Block-by-block reading
* Varint encoding for numeric fields
* Delta encoding for keys
* Additional compression techniques where appropriate
* Option to store in single or multiple files

Merkle Tree validation is supported.

---

### 4. LSM Tree

* Multiple levels
* Size-tiered compaction
* Leveled compaction
* Automatic propagation across levels

Compaction parameters are defined via configuration.

---

### 5. Cache

* LRU implementation
* Configurable maximum size
* Prevents returning stale data
* Updated on every read

---

### 6. Block Manager

* Disk segmented into fixed-size pages
* Block sizes: 4KB / 8KB / 16KB
* All I/O strictly through this layer
* Integrated LRU Block Cache

Direct file access outside this layer is not allowed.

---

### 7. Backup Mechanisms

Supported mechanisms:

* Snapshot (in-memory)
* Checkpoint (hard links)
* Full Backup
* Incremental Backup

The system allows restoring from existing backups.

---

### 8. Rate Limiter

Token Bucket algorithm:

* Configurable token count
* Configurable refill interval
* Serialized as an internal system record
* Hidden from end users

Error code: `RATE_LIMITED`

---

### 9. Probabilistic Data Structures

Supported types:

* BloomFilter
* CountMinSketch
* HyperLogLog
* SimHash

Characteristics:

* Serialized as regular records
* Not modifiable via standard PUT operations
* Merge operators used for updates
* Metadata stored in a dedicated meta block

---

### 10. Scan Operations

* `PREFIX_SCAN(prefix, pageNumber, pageSize)`
* `RANGE_SCAN(min, max, pageNumber, pageSize)`

Results:

* Sorted ascending by key
* Pagination supported

---

### 11. Iterators

* `PREFIX_ITERATE(prefix)`
* `RANGE_ITERATE(min, max)`

Supported operations:

* `next`
* `stop`

Implemented as merge iterators across Memtable and SSTable layers.

---

### 12. Batch Operations

* `BATCH_WRITE`
* `DELETE_RANGE`

Transactional guarantees:

* Atomic execution
* Single WAL entry

---

### 13. TTL (Time-To-Live)

* Keys may have TTL defined
* Expired keys are not returned during reads
* Physically removed during compaction

Error code: `KEY_EXPIRED`

---

## ❗ Error Model

The system strictly uses the custom error model, defined as:

```go
type EngineError struct {
    Code ErrorCode
    Op   string
    Err  error
}
```

No other error types are allowed.

---

## ⚙️ Configuration

All parameters are defined through an external configuration file.

Supported configuration includes:

* WAL segment size
* Memtable size
* Number of Memtable instances
* LSM levels
* Compaction algorithm
* Block size
* Cache sizes
* Rate limiter parameters

Missing configuration values are assigned default values in code.

---

## 🚀 Running the Project

1. Clone the repository:

```bash
git clone https://github.com/nickola23/KVengine-NASP.git
```

2. Run the application from the repository root (the optional argument is the config file, default `config.json`):

```bash
go run . [config.json]
```

3. Interact with the engine through CLI commands (type `help` for the full list).

4. Run the test suite:

```bash
go test ./...
```

### Configuration notes

* `WAL.SegmentMaxRecords` is the fixed WAL segment size **in blocks** of `WAL.SegmentBlockSize` bytes. Records larger than a segment continue in the next segment.
* `Memtable.MaxEntries` / `Memtable.MaxSizeKB` — a memtable is frozen when either limit is reached.
* `SSTable.BlockSizeKB` is the target (uncompressed) size of one data chunk; chunks are aligned to `Block.BlockSizeKB` blocks and may span several blocks.
* `SSTable.SingleFile` writes `<name>.sst` (header + all sections); otherwise `<name>.meta` plus one file per section.
* Snapshots, checkpoints and backups are only available when `Snapshots.Enabled` / `Backup.Enabled` are `true`.
* TTL values are given in seconds in the CLI (`put <key> <value> <ttl>`).

---

KV Engine is a full low-level storage engine implementation built from scratch, following strict architectural and academic requirements.
