#pragma once
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <list>
#include <unordered_map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace lsm {

// One key/value record as stored on disk and passed between components.
struct Entry {
    std::string key;
    std::string value;
    bool tombstone = false;
};

// LRU cache of decoded data blocks shared by all tables. Hot blocks are served
// from memory instead of a seek + read. Keyed by (file number, block index).
class BlockCache {
public:
    explicit BlockCache(std::size_t capacity_bytes) : cap_(capacity_bytes) {}
    std::shared_ptr<const std::string> get(std::uint64_t file, std::size_t block);
    void put(std::uint64_t file, std::size_t block, std::shared_ptr<const std::string> data);
    std::uint64_t hits() const { return hits_; }
    std::uint64_t misses() const { return misses_; }

private:
    using Key = std::pair<std::uint64_t, std::size_t>;
    struct KeyHash {
        std::size_t operator()(const Key& k) const { return std::hash<std::uint64_t>()(k.first * 1000003u ^ k.second); }
    };
    std::mutex mu_;
    std::size_t cap_, used_ = 0;
    std::list<std::pair<Key, std::shared_ptr<const std::string>>> lru_;  // front = most recent
    std::unordered_map<Key, decltype(lru_)::iterator, KeyHash> map_;
    std::atomic<std::uint64_t> hits_{0}, misses_{0};
};

// Sorted String Table: an immutable, sorted file of key/value records.
//
// Layout:
//   [data block 0][data block 1]...   records sorted by key, ~4 KiB per block
//   [index block]                     for each data block: last key, offset, size
//   [bloom filter]                    over every key in the file
//   [footer, 40 bytes]                index offset/size, bloom offset/size, magic
//
// A lookup reads the footer, index and bloom filter once (kept in memory),
// then needs at most ONE disk read: binary-search the index for the block
// whose last key >= target, read that block, scan it.
class SSTableWriter {
public:
    SSTableWriter(std::string path, std::size_t block_size = 4096);
    void add(const Entry& e);  // keys must arrive in strictly increasing order
    // Writes index, bloom and footer, fsyncs, closes. Returns file size.
    std::uint64_t finish();
    std::uint64_t estimated_size() const { return offset_ + block_.size(); }
    std::size_t count() const { return keys_.size(); }

private:
    void flush_block();

    std::string path_;
    std::string tmp_path_;
    std::FILE* f_;
    std::size_t block_size_;
    std::string block_;
    std::string last_key_;
    std::uint64_t offset_ = 0;
    std::string index_;
    std::uint32_t index_count_ = 0;
    std::vector<std::string> keys_;
};

class SSTable {
public:
    static std::shared_ptr<SSTable> open(const std::string& path, std::uint64_t file_number,
                                         BlockCache* cache = nullptr);
    ~SSTable();

    // nullopt: key not in this file. Entry with tombstone: key deleted here.
    std::optional<Entry> get(const std::string& key);

    const std::string& smallest() const { return smallest_; }
    const std::string& largest() const { return largest_; }
    std::uint64_t file_number() const { return number_; }
    std::uint64_t file_size() const { return size_; }
    const std::string& path() const { return path_; }

    // Delete the file once the last reader drops it (compaction made it obsolete).
    void mark_obsolete() { obsolete_ = true; }

    // Forward iterator over the whole table (used by scans and compaction).
    class Iterator {
    public:
        explicit Iterator(std::shared_ptr<SSTable> t);
        void seek(const std::string& target);
        void seek_to_first();
        bool valid() const { return valid_; }
        const Entry& entry() const { return cur_; }
        void next();

    private:
        void load_block(std::size_t idx);
        bool parse_next();

        std::shared_ptr<SSTable> t_;
        std::size_t block_idx_ = 0;
        std::shared_ptr<const std::string> block_;
        std::size_t pos_ = 0;
        Entry cur_;
        bool valid_ = false;
    };

    std::atomic<std::uint64_t> bloom_skips{0};  // stats: lookups avoided by the bloom filter

private:
    struct IndexEntry {
        std::string last_key;
        std::uint64_t offset;
        std::uint32_t size;
    };
    std::shared_ptr<const std::string> read_block(std::size_t idx);
    BlockCache* cache_ = nullptr;

    std::string path_;
    std::uint64_t number_ = 0;
    std::uint64_t size_ = 0;
    std::FILE* f_ = nullptr;
    std::mutex io_mu_;  // one seek+read at a time on the shared FILE*
    std::vector<IndexEntry> index_;
    std::string bloom_;
    std::string smallest_, largest_;
    bool obsolete_ = false;
};

}  // namespace lsm
