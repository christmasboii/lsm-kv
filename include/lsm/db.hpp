#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

namespace lsm {

struct Options {
    std::size_t memtable_bytes = 4 << 20;    // flush the memtable to an SSTable at this size
    std::size_t block_bytes = 4096;          // SSTable data block size
    std::size_t l0_compaction_trigger = 4;   // merge L0 into L1 when it has this many files
    std::size_t target_file_bytes = 2 << 20; // split L1 output files at this size
    std::size_t block_cache_bytes = 8 << 20; // LRU cache of hot data blocks
    bool sync_writes = false;                // fsync the WAL on every write (durable vs fast)
};

struct Stats {
    std::uint64_t flushes = 0;
    std::uint64_t compactions = 0;
    std::uint64_t bytes_flushed = 0;
    std::uint64_t bytes_compacted = 0;  // written by compaction (write amplification)
    std::uint64_t user_bytes = 0;       // key+value bytes written by the user
    std::uint64_t bloom_skips = 0;      // SSTable reads avoided by bloom filters
    std::uint64_t cache_hits = 0;       // block cache
    std::uint64_t cache_misses = 0;
    std::size_t l0_files = 0;
    std::size_t l1_files = 0;
};

// A persistent key-value store built as a Log-Structured Merge tree.
//
//   put/del ─► WAL (append, crash safety) ─► memtable (skiplist, RAM)
//                                                │ full
//                                                ▼
//                                     immutable memtable ─► background thread
//                                                │ flush
//                                                ▼
//                                     L0 SSTables (may overlap, newest first)
//                                                │ compaction (k-way merge)
//                                                ▼
//                                     L1 SSTables (sorted, non-overlapping)
//
// get() checks memtable → immutable memtable → L0 newest→oldest → L1, and
// returns the first hit, so newer writes shadow older ones.
//
// Thread-safe: any number of threads may call put/get/del/scan.
class DB {
public:
    static std::unique_ptr<DB> open(const std::string& dir, Options opts = {});
    ~DB();

    void put(const std::string& key, const std::string& value);
    void del(const std::string& key);
    std::optional<std::string> get(const std::string& key);

    // Visit live keys in [start, end) in order; return false from fn to stop.
    void scan(const std::string& start, const std::string& end,
              const std::function<bool(const std::string& key, const std::string& value)>& fn);

    // Block until the background thread has flushed and compacted everything pending.
    void wait_idle();
    // Force the current memtable to disk.
    void flush();
    Stats stats();

    // Testing hook: stop without flushing the memtable, as if the process died.
    // Only the WAL survives; reopening must recover every acknowledged write.
    void simulate_crash();

    struct Impl;

private:
    explicit DB(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace lsm
