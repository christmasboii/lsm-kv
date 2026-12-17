#include "wal.hpp"

#include <stdexcept>
#include <vector>

#include "util.hpp"

#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

namespace lsm {

void sync_file(std::FILE* f) {
    std::fflush(f);  // user-space buffer -> OS page cache
#ifdef _WIN32
    _commit(_fileno(f));  // OS page cache -> disk
#else
    fsync(fileno(f));
#endif
}

WalWriter::WalWriter(const std::string& path, bool sync) : sync_(sync) {
    f_ = std::fopen(path.c_str(), "ab");
    if (!f_) throw std::runtime_error("cannot open WAL " + path);
}

WalWriter::~WalWriter() { close(); }

void WalWriter::close() {
    if (f_) {
        sync_file(f_);
        std::fclose(f_);
        f_ = nullptr;
    }
}

void WalWriter::append(bool tombstone, const std::string& key, const std::string& value) {
    std::string payload;
    payload.reserve(9 + key.size() + value.size());
    payload.push_back(tombstone ? 1 : 0);
    put_u32(payload, static_cast<std::uint32_t>(key.size()));
    payload += key;
    put_u32(payload, static_cast<std::uint32_t>(value.size()));
    payload += value;

    std::string rec;
    put_u32(rec, crc32(payload));
    put_u32(rec, static_cast<std::uint32_t>(payload.size()));
    rec += payload;
    if (std::fwrite(rec.data(), 1, rec.size(), f_) != rec.size()) throw std::runtime_error("WAL write failed");
    if (sync_) sync_file(f_);  // durable before we acknowledge the write
    else std::fflush(f_);      // survives a process crash, not a power cut
}

std::size_t wal_replay(const std::string& path,
                       const std::function<void(bool, std::string, std::string)>& fn) {
    std::FILE* f = std::fopen(path.c_str(), "rb");
    if (!f) return 0;
    std::size_t n = 0;
    char hdr[8];
    std::vector<char> buf;
    while (std::fread(hdr, 1, 8, f) == 8) {
        const std::uint32_t crc = get_u32(hdr), len = get_u32(hdr + 4);
        if (len < 9 || len > (64u << 20)) break;
        buf.resize(len);
        if (std::fread(buf.data(), 1, len, f) != len) break;  // torn tail
        std::string_view payload(buf.data(), len);
        if (crc32(payload) != crc) break;  // corrupted tail
        const bool tomb = buf[0] != 0;
        const std::uint32_t klen = get_u32(buf.data() + 1);
        if (5ull + klen + 4 > len) break;
        std::string key(buf.data() + 5, klen);
        const std::uint32_t vlen = get_u32(buf.data() + 5 + klen);
        if (9ull + klen + vlen != len) break;
        std::string value(buf.data() + 9 + klen, vlen);
        fn(tomb, std::move(key), std::move(value));
        ++n;
    }
    std::fclose(f);
    return n;
}

}  // namespace lsm
