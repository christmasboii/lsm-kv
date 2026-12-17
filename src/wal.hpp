#pragma once
#include <cstdio>
#include <functional>
#include <string>

namespace lsm {

// Write-ahead log. Every write is appended here *before* it goes into the
// memtable, so that if the process crashes, the memtable (which lives only
// in RAM) can be rebuilt by replaying the log on the next open.
//
// Record format:  crc32 (4) | length (4) | payload
//                 payload = type (1) | key_len (4) | key | value_len (4) | value
//
// The CRC detects a "torn write": if power fails halfway through appending a
// record, the tail of the file is garbage. Replay stops at the first record
// whose length or checksum does not match, which is exactly the set of
// writes that were never acknowledged as durable.
class WalWriter {
public:
    explicit WalWriter(const std::string& path, bool sync);
    ~WalWriter();
    WalWriter(const WalWriter&) = delete;
    WalWriter& operator=(const WalWriter&) = delete;

    void append(bool tombstone, const std::string& key, const std::string& value);
    void close();

private:
    std::FILE* f_ = nullptr;
    bool sync_;
};

// Calls fn for every intact record; returns the number replayed.
std::size_t wal_replay(const std::string& path,
                       const std::function<void(bool tombstone, std::string key, std::string value)>& fn);

// Flush OS buffers to the physical disk (fsync / _commit).
void sync_file(std::FILE* f);

}  // namespace lsm
