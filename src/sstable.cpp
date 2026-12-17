#include "sstable.hpp"

#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <stdexcept>

#include "bloom.hpp"
#include "util.hpp"
#include "wal.hpp"

namespace lsm {

namespace {
constexpr std::uint64_t kMagic = 0x4C534D5353543031ULL;  // "LSMSST01"
constexpr std::size_t kFooter = 40;

// Record: type(1) | key_len(4) | value_len(4) | key | value
void encode(std::string& out, const Entry& e) {
    out.push_back(e.tombstone ? 1 : 0);
    put_u32(out, static_cast<std::uint32_t>(e.key.size()));
    put_u32(out, static_cast<std::uint32_t>(e.value.size()));
    out += e.key;
    out += e.value;
}

bool decode(const std::string& buf, std::size_t& pos, Entry& e) {
    if (pos + 9 > buf.size()) return false;
    e.tombstone = buf[pos] != 0;
    const std::uint32_t kl = get_u32(buf.data() + pos + 1), vl = get_u32(buf.data() + pos + 5);
    if (pos + 9 + kl + vl > buf.size()) return false;
    e.key.assign(buf.data() + pos + 9, kl);
    e.value.assign(buf.data() + pos + 9 + kl, vl);
    pos += 9 + kl + vl;
    return true;
}
}  // namespace

// ------------------------------------------------------------------ writer

SSTableWriter::SSTableWriter(std::string path, std::size_t block_size)
    : path_(std::move(path)), tmp_path_(path_ + ".tmp"), block_size_(block_size) {
    f_ = std::fopen(tmp_path_.c_str(), "wb");
    if (!f_) throw std::runtime_error("cannot create " + tmp_path_);
}

void SSTableWriter::add(const Entry& e) {
    encode(block_, e);
    last_key_ = e.key;
    keys_.push_back(e.key);
    if (block_.size() >= block_size_) flush_block();
}

void SSTableWriter::flush_block() {
    if (block_.empty()) return;
    std::fwrite(block_.data(), 1, block_.size(), f_);
    put_u32(index_, static_cast<std::uint32_t>(last_key_.size()));
    index_ += last_key_;
    put_u64(index_, offset_);
    put_u32(index_, static_cast<std::uint32_t>(block_.size()));
    ++index_count_;
    offset_ += block_.size();
    block_.clear();
}

std::uint64_t SSTableWriter::finish() {
    flush_block();
    std::string index;
    put_u32(index, index_count_);
    index += index_;
    const std::uint64_t index_off = offset_;
    std::fwrite(index.data(), 1, index.size(), f_);
    const std::string bloom = BloomFilter::build(keys_);
    const std::uint64_t bloom_off = index_off + index.size();
    std::fwrite(bloom.data(), 1, bloom.size(), f_);
    std::string footer;
    put_u64(footer, index_off);
    put_u64(footer, index.size());
    put_u64(footer, bloom_off);
    put_u64(footer, bloom.size());
    put_u64(footer, kMagic);
    std::fwrite(footer.data(), 1, footer.size(), f_);
    sync_file(f_);
    std::fclose(f_);
    f_ = nullptr;
    // Write to a temp name, then rename: readers never see a half-written table.
    std::filesystem::rename(tmp_path_, path_);
    return bloom_off + bloom.size() + kFooter;
}

// ------------------------------------------------------------------ cache

std::shared_ptr<const std::string> BlockCache::get(std::uint64_t file, std::size_t block) {
    std::lock_guard lk(mu_);
    auto it = map_.find({file, block});
    if (it == map_.end()) { ++misses_; return nullptr; }
    lru_.splice(lru_.begin(), lru_, it->second);  // move to front
    ++hits_;
    return it->second->second;
}

void BlockCache::put(std::uint64_t file, std::size_t block, std::shared_ptr<const std::string> data) {
    std::lock_guard lk(mu_);
    Key k{file, block};
    if (map_.count(k)) return;
    used_ += data->size();
    lru_.emplace_front(k, std::move(data));
    map_[k] = lru_.begin();
    while (used_ > cap_ && !lru_.empty()) {
        used_ -= lru_.back().second->size();
        map_.erase(lru_.back().first);
        lru_.pop_back();
    }
}

// ------------------------------------------------------------------ reader

std::shared_ptr<SSTable> SSTable::open(const std::string& path, std::uint64_t file_number, BlockCache* cache) {
    auto t = std::shared_ptr<SSTable>(new SSTable());
    t->cache_ = cache;
    t->path_ = path;
    t->number_ = file_number;
    t->f_ = std::fopen(path.c_str(), "rb");
    if (!t->f_) throw std::runtime_error("cannot open " + path);
    std::fseek(t->f_, 0, SEEK_END);
    t->size_ = static_cast<std::uint64_t>(std::ftell(t->f_));
    if (t->size_ < kFooter) throw std::runtime_error("truncated sstable " + path);

    auto read_at = [&](std::uint64_t off, std::uint64_t len) {
        std::string s(len, '\0');
        std::fseek(t->f_, static_cast<long>(off), SEEK_SET);
        if (std::fread(s.data(), 1, len, t->f_) != len) throw std::runtime_error("short read " + path);
        return s;
    };
    const std::string footer = read_at(t->size_ - kFooter, kFooter);
    if (get_u64(footer.data() + 32) != kMagic) throw std::runtime_error("bad magic in " + path);
    const std::string index = read_at(get_u64(footer.data()), get_u64(footer.data() + 8));
    t->bloom_ = read_at(get_u64(footer.data() + 16), get_u64(footer.data() + 24));

    const std::uint32_t n = get_u32(index.data());
    std::size_t p = 4;
    for (std::uint32_t i = 0; i < n; ++i) {
        IndexEntry ie;
        const std::uint32_t kl = get_u32(index.data() + p);
        ie.last_key.assign(index.data() + p + 4, kl);
        p += 4 + kl;
        ie.offset = get_u64(index.data() + p);
        ie.size = get_u32(index.data() + p + 8);
        p += 12;
        t->index_.push_back(std::move(ie));
    }
    if (!t->index_.empty()) {
        t->largest_ = t->index_.back().last_key;
        auto first = t->read_block(0);
        std::size_t pos = 0;
        Entry e;
        if (decode(*first, pos, e)) t->smallest_ = e.key;
    }
    return t;
}

SSTable::~SSTable() {
    if (f_) std::fclose(f_);
    if (obsolete_) {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }
}

std::shared_ptr<const std::string> SSTable::read_block(std::size_t idx) {
    if (cache_)
        if (auto hit = cache_->get(number_, idx)) return hit;
    const IndexEntry& ie = index_[idx];
    auto s = std::make_shared<std::string>(ie.size, '\0');
    {
        std::lock_guard lk(io_mu_);
        std::fseek(f_, static_cast<long>(ie.offset), SEEK_SET);
        if (std::fread(s->data(), 1, ie.size, f_) != ie.size) throw std::runtime_error("short block read " + path_);
    }
    if (cache_) cache_->put(number_, idx, s);
    return s;
}

std::optional<Entry> SSTable::get(const std::string& key) {
    if (index_.empty() || key < smallest_ || key > largest_) return std::nullopt;
    if (!BloomFilter::may_contain(bloom_, key)) {
        ++bloom_skips;
        return std::nullopt;
    }
    // First block whose last key >= key.
    auto it = std::lower_bound(index_.begin(), index_.end(), key,
                               [](const IndexEntry& ie, const std::string& k) { return ie.last_key < k; });
    if (it == index_.end()) return std::nullopt;
    const auto block = read_block(static_cast<std::size_t>(it - index_.begin()));
    std::size_t pos = 0;
    Entry e;
    while (decode(*block, pos, e)) {
        if (e.key == key) return e;
        if (e.key > key) break;
    }
    return std::nullopt;
}

// ------------------------------------------------------------------ iterator

SSTable::Iterator::Iterator(std::shared_ptr<SSTable> t) : t_(std::move(t)) {}

void SSTable::Iterator::load_block(std::size_t idx) {
    block_idx_ = idx;
    pos_ = 0;
    static const auto empty = std::make_shared<const std::string>();
    block_ = idx < t_->index_.size() ? t_->read_block(idx) : empty;
}

bool SSTable::Iterator::parse_next() {
    while (true) {
        if (decode(*block_, pos_, cur_)) return true;
        if (block_idx_ + 1 >= t_->index_.size()) return false;
        load_block(block_idx_ + 1);
    }
}

void SSTable::Iterator::seek_to_first() {
    if (t_->index_.empty()) { valid_ = false; return; }
    load_block(0);
    valid_ = parse_next();
}

void SSTable::Iterator::seek(const std::string& target) {
    auto& idx = t_->index_;
    auto it = std::lower_bound(idx.begin(), idx.end(), target,
                               [](const IndexEntry& ie, const std::string& k) { return ie.last_key < k; });
    if (it == idx.end()) { valid_ = false; return; }
    load_block(static_cast<std::size_t>(it - idx.begin()));
    while ((valid_ = parse_next()) && cur_.key < target) {}
}

void SSTable::Iterator::next() { valid_ = parse_next(); }

}  // namespace lsm
