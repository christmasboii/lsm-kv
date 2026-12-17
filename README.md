# LSM-Tree Key-Value Store (C++20)

A persistent, crash-safe key-value storage engine built the way LevelDB and
RocksDB are: a write-ahead log, a skiplist memtable, immutable sorted
SSTables with Bloom filters and a block cache, and background compaction.
Thread-safe, no dependencies, tested under AddressSanitizer, UBSan and
ThreadSanitizer.

```
 put/del ──► WAL (append + CRC) ──► memtable (skiplist)
                                        │ full (4 MiB)
                                        ▼
                         immutable memtable ──► background thread
                                        │ flush
                                        ▼
                    L0: SSTables, newest first, ranges may overlap
                                        │ compaction (k-way merge, drop shadowed
                                        ▼  versions and tombstones)
                    L1: SSTables, sorted, non-overlapping, ~2 MiB each

 get: memtable → immutable → L0 (newest→oldest) → L1 (binary search)
      each SSTable: key range check → Bloom filter → index → 1 block read (or cache hit)
```

## Results

Linux CI runner (GitHub Actions, Ubuntu 26.04), 500,000 keys, 100-byte
values, 4 MB memtable, WAL on without per-write fsync (`./build/lsm_bench 500000`):

| workload | throughput | latency |
|---|---|---|
| sequential writes | 389,319 ops/s | 2.6 µs/op |
| random writes (overwrites) | 67,512 ops/s | 14.8 µs/op |
| random reads, key present | 238,870 ops/s | 4.2 µs/op |
| random reads, key missing | 4,895,555 ops/s | 0.2 µs/op |
| 10k-key range scans | 610 scans/s | 1.6 ms/scan |

- 74 flushes and 18 L0→L1 compactions during the run.
- Write amplification 6.54x: each user byte is written about 6.5 times to
  SSTables by flushing and compaction (the cost LSM trees pay for fast writes).
- Bloom filters skipped 931,038 SSTable reads; that is why missing-key reads
  are 20x faster than present-key reads.
- Block cache hit rate 9.7% on uniformly random reads (little locality to
  exploit; a skewed workload would hit far more often).

## Features

- `put`, `get`, `del`, ordered range `scan`, any number of threads
- **Write-ahead log** with CRC-32 per record; recovery replays it and safely
  ignores a torn last record
- **Skiplist memtable**; full memtables are flushed by a **background thread**
  while writes continue into a fresh one (writes stall only if a second one
  fills before the first is flushed)
- **SSTables:** 4 KiB data blocks, a sparse index, a **Bloom filter**
  (~1% false positives at 10 bits/key), atomic temp-file + rename
- **Leveled compaction** (two levels) with a k-way merge; deletes become
  tombstones that are dropped when they reach the bottom level
- **Shared LRU block cache** for hot blocks
- **MANIFEST** records the live files; old files are deleted only after the
  last reader releases them (reference-counted, copy-on-write versions)
- Stats: flushes, compactions, write amplification, Bloom skips, cache hit rate

## Build, test, try it

```bash
cmake -S . -B build && cmake --build build -j
./build/lsm_tests
./build/lsm_bench 500000
./build/lsm_cli /tmp/mydb      # put k v | get k | del k | scan a z | stats
```

Tests: skiplist and Bloom filter (no false negatives, measured FP rate);
put/get/delete; **20,000 random operations checked against `std::map`**
through ~270 flushes and ~90 compactions, then again after reopening;
range scans with shadowed and deleted keys; **crash recovery** (the process
"dies" with an unflushed memtable and every acknowledged write comes back from
the WAL); a **torn WAL tail**; 4 writer threads with concurrent readers.

## Layout

```
include/lsm/db.hpp  public API, options, stats
src/db.cpp          write path, read path, flush, compaction, recovery, manifest
src/skiplist.hpp    memtable               src/wal.*       write-ahead log
src/sstable.*       table writer/reader/iterator, block cache
src/bloom.hpp       Bloom filter           src/util.hpp    encoding, CRC-32, hashing
```

---

## Study guide

### Why LSM trees?

A B-tree (what Postgres and MySQL use) updates pages **in place**: each
random write turns into a random disk write. An LSM tree turns all writes
into **sequential** appends: log + in-memory buffer, flushed later as a big
sorted file. Sequential I/O is far faster on both SSDs and disks, so LSM
trees win on write-heavy workloads. Cassandra, RocksDB (used inside MySQL,
Kafka Streams, CockroachDB), LevelDB, ScyllaDB and HBase are all LSM-based.

The price: a key may live in several files, so **reads** may check several
places, and data is rewritten several times by compaction. The three costs
trade off against each other (the "RUM conjecture"):

| | meaning | here |
|---|---|---|
| write amplification | bytes written to disk ÷ bytes the user wrote | measured by `lsm_bench` |
| read amplification | files touched per lookup | reduced by Bloom filters, L1 binary search, cache |
| space amplification | disk used ÷ live data size | old versions linger until compaction |

### The write path

1. Append the record to the **WAL** (crash safety). `sync_writes=true`
   fsyncs each write (durable through power loss, slow); `false` flushes
   to the OS (survives a process crash, ~100x faster). Real databases batch
   many writes into one fsync (**group commit**).
2. Insert into the **memtable**, a skiplist kept sorted in memory.
3. When the memtable reaches 4 MiB it becomes **immutable**; a background
   thread writes it out as an SSTable and then deletes its WAL.

### The read path

Newest data wins, so look in order: memtable, immutable memtable, L0 files
newest-first, then L1. For each file: skip it if the key is outside its
[smallest, largest] range; skip it if the **Bloom filter** says "definitely
not here"; otherwise binary search the **index** for the right block and read
that one 4 KiB block (or get it from the **block cache**).

A deleted key is a **tombstone**, not an absence: the older value might still
sit in an older file, and the tombstone must hide it.

### Bloom filters

m bits, k hash functions. Insert: set k bits. Query: if any of the k bits is
0, the key is definitely absent; if all are 1, it is *probably* present.
False-positive rate ≈ (1 − e^(−kn/m))^k; with m/n = 10 bits per key and
k = 7 it's about 1% (the test measures ~0.8%). Lookups for missing keys skip
almost all disk reads: compare `readmissing` with `readrandom` in the
benchmark.

### Compaction

L0 files come straight from memtables, so their key ranges overlap. When L0
has 4 files, they are merged with the overlapping L1 files using a **k-way
merge** (like merging k sorted lists): for each key keep only the newest
version, and drop tombstones because L1 is the bottom level, where nothing
older can exist. Output is split into ~2 MiB files whose ranges don't overlap,
so a lookup in L1 is a binary search to exactly one file.

RocksDB generalises this to many levels, each ~10x larger, compacting one
file at a time to bound write amplification to roughly 10 per level.
**Size-tiered** compaction (Cassandra's default) instead merges similar-sized
files: lower write amplification, higher space and read amplification.

### Crash safety, step by step

- WAL records carry a CRC; replay stops at the first bad one, which can only
  be a record that was never acknowledged.
- SSTables are written to `NNNNNN.sst.tmp`, fsynced, then **renamed**. Rename
  is atomic, so nobody ever sees half a table.
- The MANIFEST is rewritten the same way (temp + rename).
- A WAL is deleted only **after** the manifest lists the SSTable holding its
  data. A crash between the two just replays data that is already on disk,
  which is harmless because replaying a write is idempotent.

### Concurrency design

- One mutex guards the small mutable state (memtable pointer, version
  pointer). Disk work happens outside it.
- A `Version` (list of live tables) is **immutable**; flush and compaction
  build a new one and swap the pointer (copy-on-write). A reader grabs a
  `shared_ptr` snapshot and reads without any lock, even if compaction
  replaces those files meanwhile.
- Obsolete SSTables delete themselves in their destructor, i.e. only when the
  last reader drops its reference.
- A condition variable wakes the background thread; another lets writers wait
  ("write stall") when flushing falls behind, which is back-pressure.

### Ideas for extension

Multi-level compaction · group commit · snapshots and MVCC via sequence
numbers · prefix compression in blocks · `mmap` or `pread` for lock-free reads
· compression (Snappy/LZ4) · a network server on top.
