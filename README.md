# aydb — *All Your DataBase*

**Windows/SMB-Optimized Embedded Storage Engine & Lightweight SQL Runtime in Zero-Dependency Rust**

[![CI Windows](https://toyoshim-i.github.io/aydb/badges/ci-windows.svg)](https://toyoshim-i.github.io/aydb/waterfall.html#bot-windows)
[![CI Linux](https://toyoshim-i.github.io/aydb/badges/ci-linux.svg)](https://toyoshim-i.github.io/aydb/waterfall.html#bot-linux)
[![CI macOS](https://toyoshim-i.github.io/aydb/badges/ci-macos.svg)](https://toyoshim-i.github.io/aydb/waterfall.html#bot-macos)
[![CI Formal](https://toyoshim-i.github.io/aydb/badges/ci-formal.svg)](https://toyoshim-i.github.io/aydb/waterfall.html#bot-formal)

Rendered documentation: <https://toyoshim-i.github.io/aydb/>. CI waterfall & history: <https://toyoshim-i.github.io/aydb/waterfall.html>. Latest test and benchmark results: <https://toyoshim-i.github.io/aydb/results.html>.

`aydb` is an embedded storage engine designed from first principles to unify two workloads that traditionally conflict in desktop and edge applications:
1. **High-Frequency ACID State & Configuration Updates:** Small records (tens to hundreds of bytes) requiring durability on commit return (a device flush shared by concurrent commits) without flushing multi-megabyte buffered cache pages or stalling on random B-Tree page writes.
2. **Large-Scale Bounded Blob Caching (`MAX_BYTES` + LRU):** Multi-kilobyte to multi-megabyte payloads (such as HTTP caches or media assets) experiencing high churn, strict quota enforcement, and read-heavy access—where traditional B-Trees suffer from overflow-page fragmentation and classic LSM-Trees suffer from compaction write amplification.

Built with **zero external runtime crate dependencies**, `aydb` is engineered specifically for the realities of **Windows NTFS, SMB/CIFS network shares (roaming profiles / folder redirection), and enterprise antivirus minifilter drivers**, while providing clean cross-platform portability to Linux and macOS.

---

## Key Architectural Highlights

```mermaid
flowchart TB
    subgraph SQL["SQL & API Layer"]
        VTAB["SQLite Virtual Table Adapter (src/vtab/)<br/>Zero-Copy FFI Column Projection + Constraint/ORDER BY Pushdown"]
        KVAPI["Native Ordered KV & Table API (src/engine/)<br/>get_row / put_row / scan_table / lookup_by_secondary_index"]
    end

    subgraph Memory["Bounded Process Heap"]
        MT["Writable MemTable (src/memtable/)<br/>Inline Values (< 1 KB) + 23-Byte BlobPtrs (>= 1 KB)"]
        FENCE["Sparse Fence Pointers & Bloom Filters (src/index/)<br/>1st Key per 4 KB Block + 10 bits/key Filter"]
        VCACHE["Verified Block & Blob Caches (src/cache/)<br/>Default 4 MB Each, Avoids Repeated Syscalls & CRC"]
        LRU["Zero-I/O LRU AccessTracker (src/lru/)<br/>Coalesces SELECT Timestamp Hits in RAM"]
    end

    subgraph Disk["OS Cache Manager & Non-Volatile Storage (dwShareMode = 0)"]
        META["boot_meta.db (8 KB Ping-Pong)<br/>Rename-Free Atomic Manifest + Deferred GC"]
        WAL["Dual-Stream Epoch WAL (src/wal/)<br/>wal_sync.db (8 MB, flushed per commit) & wal_buf.db (16 MB Buffered)"]
        IDX["idx_<SeqID>.db (RANDOM_ACCESS)<br/>Immutable 4 KB Offset-Indexed SSTables"]
        BLOB["blob_std_<SeqID>.db & blob_lru_<TblID>_<SeqID>.db<br/>Append-Only Blobs (Random Point Read + Buffered Append)"]
    end

    VTAB --> KVAPI
    KVAPI --> MT
    KVAPI --> FENCE
    KVAPI --> LRU
    MT -->|"Multi-Sector Coalesced Commit"| WAL
    MT -->|"Sequential Flush"| IDX
    FENCE -->|"Single 4 KB pread"| IDX
    KVAPI -->|"Write-Blob-Before-WAL"| BLOB
    IDX -.->|"23-Byte BlobPtr Dereference"| BLOB
```

* **WiscKey-Style Key-Value Separation:** Values `< 1 KB` are stored inline inside the sorted index so point lookups finish in a single read. Values `>= 1 KB` are appended directly to immutable `blob_*.db` files using a **`Write-Blob-Before-WAL`** protocol protected by end-to-end `CRC32C`, while the WAL and `idx_*.db` store only a **23-byte `BlobPtr`**. Index compaction never copies large blobs.
* **Bounded Heap with the OS Page Cache as the Primary Cache:** Instead of a large user-space buffer pool, `aydb` retains **Sparse Fence Pointers** (the first key of each 4 KB block) and **10-bit/key Bloom Filters** in heap memory, issuing direct positional `ReadFile` (`OVERLAPPED`) / `pread` calls backed by the Windows Cache Manager. Small, strictly bounded verified caches keep the hottest index blocks and blobs in user space.
* **Dual-Stream Fixed-Size Epoch WAL (`wal_sync.db` & `wal_buf.db`):** Pre-allocated fixed-size ring buffers recycled via monotonically increasing `WalEpoch` headers without file truncation or zero-fill stalls. Separating `wal_sync.db` (flushed on every commit, with concurrent commits sharing a flush) from `wal_buf.db` allows synchronous configuration commits to complete without inadvertently flushing megabytes of dirty buffered cache pages.
* **Rename-Free Atomic Metadata & Antivirus Resilience:** Never invokes `MoveFileEx` (atomic rename), which frequently triggers `ERROR_SHARING_VIOLATION` under Windows Defender or Samba shares. Segment switches are committed atomically via an 8 KB double-buffered (`Slot A` / `Slot B`) `boot_meta.db` with a persistent `PendingDeleteList` for deferred garbage collection.
* **Copy-Less Per-Table LRU Eviction & Zero-Write `SELECT` Tracking:** Tables configured with `max_bytes` isolate their blobs into per-table generational files (`blob_lru_<TblID>_<SeqID>.db`). Read hits coalesce access timestamps in RAM (`AccessTracker`) with **zero disk writes**, and when an older blob generation becomes 100% evicted, the entire file is unlinked in $O(1)$ without copying a single live byte.

---

## Benchmark Highlights vs. Vanilla SQLite (`WAL` Mode)

The charts below are regenerated from the CI results on every push to `main`: one run per operating system on shared GitHub-hosted runners, so they are noisy. Exact values, test status, and raw logs are published at <https://toyoshim-i.github.io/aydb/results.html>.

All benchmarks compare `aydb` (exercised through its SQLite `sqlite3_module` Virtual Table adapter over identical SQL queries) against native Vanilla SQLite (`PRAGMA journal_mode = WAL`) on the same machine with **equivalent durability guarantees** (`WalStreamMode::BufferedImmediateOsCache` writing every commit to the OS page cache vs. SQLite `PRAGMA synchronous = NORMAL`, and `WriteDurability::SyncTransactional` on `wal_sync.db` vs. SQLite `PRAGMA synchronous = FULL`) after passing a **pre-benchmark differential SQL result/state verification suite** (`verify_differential_sql_equivalence` in `examples/standard_sql_bench.rs` covering mixed numeric types, column affinities, `COLLATE NOCASE`/`RTRIM`, failed `UNIQUE` constraint statements, `SAVEPOINT`/`ROLLBACK TO`, cross-connection snapshot isolation, and mixed native-SQLite + `aydb` transactions (coordinated via `xSync`)):

<p align="center"><a href="https://toyoshim-i.github.io/aydb/results.html"><img src="https://toyoshim-i.github.io/aydb/charts/speedtest.svg" alt="Speedtest1-style workload, aydb relative to SQLite" width="100%"/></a></p>
<p align="center"><a href="https://toyoshim-i.github.io/aydb/results.html"><img src="https://toyoshim-i.github.io/aydb/charts/tpcb.svg" alt="TPC-B-style workload, aydb relative to SQLite" width="100%"/></a></p>

<details>
<summary><b>More charts (YCSB-style A–F, SSTable mode, application scenarios)</b></summary>
<br/>
<p align="center"><a href="https://toyoshim-i.github.io/aydb/results.html"><img src="https://toyoshim-i.github.io/aydb/charts/ycsb-256.svg" alt="YCSB-style workloads with 256 B values, aydb relative to SQLite" width="100%"/></a></p>
<p align="center"><a href="https://toyoshim-i.github.io/aydb/results.html"><img src="https://toyoshim-i.github.io/aydb/charts/ycsb-2048.svg" alt="YCSB-style workloads with 2 KB values, aydb relative to SQLite" width="100%"/></a></p>
<p align="center"><a href="https://toyoshim-i.github.io/aydb/results.html"><img src="https://toyoshim-i.github.io/aydb/charts/sstable.svg" alt="On-disk SSTable evaluation, aydb relative to SQLite" width="100%"/></a></p>
<p align="center"><a href="https://toyoshim-i.github.io/aydb/results.html"><img src="https://toyoshim-i.github.io/aydb/charts/scenarios.svg" alt="Application scenarios, aydb relative to SQLite" width="100%"/></a></p>
</details>

> **Dataset Scale, Workload Scope, & Failure-Model Transparency:**
> * **Workload Coverage:** `examples/standard_sql_bench.rs` implements selected **`Speedtest1`-style** (`Tests 100–240`), **`YCSB`-style** (`Workloads A–F`), and **`TPC-B`-style** (`pgbench`-like 4-table OLTP) workloads rather than full certified/official benchmark suites.
> * **Warm OS Cache vs. Larger-Than-RAM Datasets:** With the default `memtable_capacity_bytes = 4 MB`, datasets whose index footprint is `< 4 MB` (`Speedtest1`-style `5,000` rows $\approx 600\text{ KB}$, `YCSB`-style `256 B` `4,000` rows $\approx 1.1\text{ MB}$, `TPC-B`-style `2,000` accounts $\approx 300\text{ KB}$) serve index lookups from the in-memory `MemTable` (`BTreeMap`) while logging every commit to the OS page cache (`wal_buf.db`) or non-volatile media (`wal_sync.db`). Lowering `memtable_capacity_bytes = 128 KB` forces `idx_*.db` SSTable flushes and size-tiered compactions ([Chapter 2.3 §4](docs/phase2/03_STANDARD_SQL_BENCHMARKS.md)), exercising positional `ReadFile(OVERLAPPED)` calls against warm OS page cache; establishing cold-storage or larger-than-RAM behavior requires multi-gigabyte datasets beyond these quick-running examples.
> * **Durability Contract:** `SyncTransactional` commits are durable on return (earlier buffered commits are made durable first); `BufferedFast` commits survive process crashes but an OS crash or power loss may roll back the most recent ones. Crash consistency relies on CRC-verified WAL/`boot_meta`/blobs and assumes the storage honours flush/write-through. A WAL or metadata slot write/sync failure poisons the engine (mutations fail until reopen, reads continue; the failed operation's on-disk outcome is then unknown). Files potentially referenced by an uncertain metadata update are retained until recovery. A failed WAL commit is never partially applied, and both WAL epochs are rotated on every open.
> * **Local Host & Simulated Fault Model:** The charts come from shared CI runners, not from dedicated hardware. Power-loss and I/O fault tests in `examples/reliability_bench.rs` use deterministic in-memory simulation (`FaultInjectingFs`) and do not substitute for physical power-cut hardware testing or live SMB network-outage/reconnection testing.

---

## Documentation

Start with the **[Documentation Guide](docs/README.md)**. Application documentation is separate from the design textbook:

* **[Public API Boundaries](docs/reference/PUBLIC_API.md)** — Native storage and SQLite entry points, advanced integration surfaces, and implementation details.
* **[Native Storage Guide](docs/guides/NATIVE_STORAGE.md)** — Open/reopen, byte rows, transactions, durability, quotas, and error recovery.
* **[SQLite Adapter Guide](docs/guides/SQLITE.md)** — Persistent setup, parameterized SQL, adapter options, and limitations.
* **[API Reference Guide](docs/reference/README.md)** — Method/configuration map and local Rustdoc generation.

### Living Textbook (`docs/phase1/`, `docs/phase2/`)

This repository is structured as a **"Build-to-Learn" Living Textbook**. Every subsystem is accompanied by a dedicated chapter in [`docs/`](docs/) featuring architectural motivation, Mermaid state and sequence diagrams, RFC-style ASCII byte layouts, crash-safety proofs, and reproducible empirical benchmarks.

### Master Architecture Specification
* **[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)** — High-level requirements, single-host exclusive SMB handle model (`dwShareMode = 0`), OS Cache Manager file segregation, WiscKey separation, crash recovery protocols, and the phased roadmap including planned search capabilities.

### Phase 1: Core Storage Engine & Ordered KV API (`docs/phase1/`)
* **[Chapter 1.0: Phase 1 Architecture Overview](docs/phase1/00_OVERVIEW.md)** — Why B-Trees and classic LSM-Trees struggle on hybrid desktop workloads; memory hierarchy across Process Heap, OS Page Cache (256 KB VACBs), and Disk; end-to-end read, write, flush, and compaction walkthroughs.
* **[Chapter 1.1: PAL (`PlatformFile`) & OS Cache Interaction](docs/phase1/01_PAL_AND_OS_CACHE.md)** — Win32 `OVERLAPPED` positional I/O, SMB `Read-Write-Handle (RWH)` lease preservation, `\\?\` extended-length path normalization, `RANDOM_ACCESS` vs. `SEQUENTIAL_SCAN` kernel hints, and POSIX equivalents.
* **[Chapter 1.2: `boot_meta.db` Ping-Pong Manifest & Deferred GC](docs/phase1/02_BOOT_META_AND_GC.md)** — 8 KB double-buffered (`Slot A` / `Slot B`) atomic metadata layout, dual `CRC32C` verification, generation promotion, and rename-free deferred garbage collection (`PendingDeleteList`).
* **[Chapter 1.3: Dual-Stream Fixed-Size Epoch WAL & Crash Recovery](docs/phase1/03_EPOCH_WAL_AND_RECOVERY.md)** — Pre-allocated 4 KB sector rings (`wal_sync.db` & `wal_buf.db`), `WalEpoch` wrap-around without zero-filling, multi-sector record fragmentation (`Full`/`First`/`Middle`/`Last`), multi-sector batch coalescing, and deterministic LSN merge-sort recovery.
* **[Chapter 1.4: WiscKey Blob Separation, 4 KB Index Segments, & MemTable](docs/phase1/04_WISCKEY_AND_SEGMENTS.md)** — `Write-Blob-Before-WAL` consistency protocol, append-only `blob_*.db` framing, offset-indexed 4 KB SSTable blocks (`idx_*.db`), Sparse Fence Pointers, double-hashed Bloom Filters, and copy-free blob compaction.
* **[Chapter 1.5: Capped Tables (`MAX_BYTES`), Zero-Write LRU, & Ordered KV API](docs/phase1/05_CAPPED_LRU_AND_KV_API.md)** — Memcomparable key encoding (`src/index/key_codec.rs`), bounded in-memory `AccessTracker` coalescing, lazy promotion during quota eviction, copy-less `blob_lru` segment unlinking, and the `StorageEngine` API.

### Phase 2: SQLite Virtual Table Adapter & Comparative Benchmarks (`docs/phase2/`)
* **[Chapter 2.0: Phase 2 Overview](docs/phase2/00_OVERVIEW.md)** — Bridging SQLite's VDBE bytecode engine to `aydb` via `sqlite3_module` and zero-dependency `winsqlite3.dll` / `libsqlite3` FFI.
* **[Chapter 2.1: SQLite Virtual Table Adapter, Row Codec, & Constraint Pushdown](docs/phase2/01_SQLITE_VTAB_ADAPTER.md)** — $O(1)$ offset-indexed binary `RowCodec`, zero-copy FFI column projection (`project_column_zero_copy`), `xBestIndex` constraint/`ORDER BY` pushdown, reusable contiguous cursor byte slabs (`AydbCursor::slab`), persistent hash-derived `ROWID` mapping (`rowid_map.rs`), and `xBegin`/`xCommit`/`xRollback` transaction coalescing.
* **[Chapter 2.2: Hybrid Workload Benchmarks vs. Vanilla SQLite](docs/phase2/02_SQLITE_VS_AYDB_BENCHMARKS.md)** — Deep-dive evaluation of synchronous configuration updates, `MAX_BYTES`-bounded 16 KB blob caching, and read-heavy LRU access tracking.
* **[Chapter 2.3: Selected Standard SQL Benchmark Workloads (`Speedtest1`-Style, `YCSB`-Style, `TPC-B`-Style)](docs/phase2/03_STANDARD_SQL_BENCHMARKS.md)** — Pre-benchmark differential SQL equivalence verification, methodology, results, and architectural root-cause analysis across `Speedtest1`-style, `YCSB`-style (`Workloads A–F`), and `TPC-B`-style workloads.

---

## Repository Structure

```text
aydb/
├── Cargo.toml
├── README.md
├── docs/
│   ├── ARCHITECTURE.md                       # Master architecture specification
│   ├── guides/                               # Application guides (Native, SQLite, SQLite Differences)
│   ├── phase1/                               # Phase 1: Storage Engine textbook (Chapters 1.0 - 1.5)
│   ├── phase2/                               # Phase 2: SQLite VTab & Benchmarks (Chapters 2.0 - 2.3)
│   └── reference/                            # API boundaries & method/config reference
├── formal/
│   └── lean/                                 # Lean 4 state-machine proofs, axiom checks & trace oracle
├── tools/
│   ├── build_site.py                         # GitHub Pages Site & Chart Generator
│   └── test_build_site.py                    # Unit tests for site & chart generator
├── src/
│   ├── lib.rs                                # Crate root & module exports
│   ├── cache/mod.rs                          # Bounded Verified Block & Blob Caches
│   ├── util/                                 # Shared utilities (CRC32C, ByteReader, test helpers)
│   │   ├── mod.rs
│   │   ├── crc32c.rs
│   │   ├── byte_reader.rs
│   │   └── test_util.rs
│   ├── pal/                                  # Platform Abstraction Layer (Win32 OVERLAPPED / Unix pread)
│   │   ├── mod.rs
│   │   ├── path.rs
│   │   ├── test_fs.rs
│   │   ├── unix.rs
│   │   └── windows.rs
│   ├── meta/mod.rs                           # 8 KB Ping-Pong boot_meta.db & Deferred GC
│   ├── wal/                                  # Dual-Stream Fixed-Size Epoch WAL & Ordered Crash Recovery
│   │   ├── mod.rs
│   │   └── recovery.rs
│   ├── blob/mod.rs                           # Append-only Standard & Per-Table LRU Blob Segments
│   ├── index/                                # 4 KB Block SSTables, Key Codec, Sparse Fence Pointers & Bloom Filter
│   │   ├── mod.rs
│   │   ├── bloom.rs
│   │   ├── compaction.rs
│   │   ├── cursor.rs
│   │   └── key_codec.rs
│   ├── memtable/mod.rs                       # Bounded In-Memory B-Tree MemTable
│   ├── lru/mod.rs                            # Zero-I/O AccessTracker & Capped Table Metadata
│   ├── engine/                               # StorageEngine Coordinator, Transactions, Scans, Compaction, Eviction & Salvage
│   │   ├── mod.rs
│   │   ├── blobs.rs
│   │   ├── catalog.rs
│   │   ├── compaction.rs
│   │   ├── crash_tests/
│   │   ├── eviction.rs
│   │   ├── open.rs
│   │   ├── reader.rs
│   │   ├── rowid.rs
│   │   ├── salvage.rs
│   │   ├── scan.rs
│   │   ├── snapshot.rs
│   │   ├── tests/
│   │   ├── tx.rs
│   │   ├── tx_fsm.rs
│   │   ├── unique_index.rs
│   │   └── wal_links.rs
│   └── vtab/                                 # SQLite Virtual Table Adapter
│       ├── mod.rs
│       ├── catalog_probe.rs
│       ├── compaction_worker.rs
│       ├── connection.rs
│       ├── constraints.rs
│       ├── cursor.rs
│       ├── ddl.rs
│       ├── ddl_slot.rs
│       ├── dml.rs
│       ├── ffi.rs
│       ├── lifecycle.rs
│       ├── planner.rs
│       ├── row_codec.rs
│       ├── rowid_map.rs
│       ├── snapshot.rs
│       ├── tx_callbacks.rs
│       ├── unique_key.rs
│       └── unique_migration.rs
└── examples/
    ├── pal_bench.rs                          # Step 1-1: OS Cache & Positional I/O microbenchmarks
    ├── meta_wal_bench.rs                     # Step 1-2/1-3: Ping-Pong Meta & Dual-Stream WAL benchmarks
    ├── wisckey_bench.rs                      # Step 1-4: WiscKey vs. Inline LSM Compaction benchmarks
    ├── lru_engine_bench.rs                   # Step 1-5: Zero-I/O LRU & Quota Eviction benchmarks
    ├── concurrent_read_bench.rs              # Read Scaling Across Threads
    ├── concurrent_write_bench.rs             # Group Commit & Reads During Synchronous Writes
    ├── tx_isolation_read_bench.rs            # Non-Owner Read Cost During Transactions
    ├── compaction_latency_bench.rs           # Commit Latency: Inline vs. Background Compaction
    ├── auto_key_bench.rs                     # Automatic-Key INSERT: aydb vs. Native SQLite
    ├── reliability_bench.rs                  # Crash-Consistency & Fault-Injection Suite
    ├── sqlite_vs_aydb_bench.rs               # Step 2-2: Hybrid Workload SQLite vs. aydb benchmarks
    └── standard_sql_bench.rs                 # Step 2-3: Differential SQL check & Speedtest1/YCSB/TPC-B-style benchmarks
```

---

## Quick Start: Running Tests & Benchmarks

### 1. Run Unit, Integration, & Crash-Consistency Regression Suites
`aydb` includes comprehensive unit, crash-recovery, torn-write, compaction, LRU eviction, SQLite Virtual Table integration tests, and a deterministic fault-injection / audit regression benchmark suite (`reliability_bench`):

```powershell
cargo test
cargo run --release --example reliability_bench
```

### 2. Run Comparative SQL Benchmarks (Phase 2)
Compare `aydb` against Vanilla SQLite (`WAL` mode) on your machine:

```powershell
# Differential SQL Verification + Selected Speedtest1-Style, YCSB-Style (A-F), and TPC-B-Style Workloads
cargo run --release --example standard_sql_bench

# Hybrid Desktop Workloads: Sync Config Updates, Bounded 16 KB Blob Cache, & LRU Reads
cargo run --release --example sqlite_vs_aydb_bench

# Automatic-Key INSERT (NULL INTEGER PRIMARY KEY), with and without a UNIQUE column
cargo run --release --example auto_key_bench
```

### 3. Run Storage Subsystem Microbenchmarks (Phase 1)

```powershell
cargo run --release --example pal_bench
cargo run --release --example meta_wal_bench
cargo run --release --example wisckey_bench
cargo run --release --example lru_engine_bench
```

---

## Roadmap Status

- [x] **Phase 1:** Core Storage Engine in Rust & Low-Level Ordered KV API (`pal`, `meta`, `wal`, `blob`, `index`, `memtable`, `lru`, `engine`)
- [x] **Phase 2:** SQLite Virtual Table Adapter (`sqlite3_module`) & Comparative Benchmark Verification (`Speedtest1`, `YCSB A–F`, `TPC-B`, Hybrid Workloads)
- [ ] **Phase 3:** Native Lightweight SQL Frontend (Self-contained SQL Parser + Deterministic Rule-Based Optimizer + Volcano/Pipeline Iterator Execution Engine with native `WITH (MAX_BYTES = ..., EVICTION = 'LRU')` DDL)
