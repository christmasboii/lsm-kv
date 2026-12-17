#include "lsm/db.hpp"

#include <algorithm>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <vector>

#include "skiplist.hpp"
#include "sstable.hpp"
#include "wal.hpp"

namespace fs = std::filesystem;

namespace lsm {

namespace {

struct MemTable {
    SkipList list;
    std::size_t bytes = 0;
    std::uint64_t wal_number = 0;
    std::unique_ptr<WalWriter> wal;
};

using TablePtr = std::shared_ptr<SSTable>;

// The set of live SSTables. Immutable once published: writers build a new
// Version and swap the pointer, so readers holding the old one are never
// disturbed (copy-on-write, like RCU).
struct Version {
    std::vector<TablePtr> l0;  // newest first; key ranges may overlap
    std::vector<TablePtr> l1;  // sorted by key range; never overlap
};
using VersionPtr = std::shared_ptr<const Version>;

std::string file_name(const std::string& dir, std::uint64_t n, const char* ext) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%06llu.%s", static_cast<unsigned long long>(n), ext);
    return (fs::path(dir) / buf).string();
}

// ---- merging iterator ------------------------------------------------------
// Inputs are ordered newest first. At each step emit the smallest key; if
// several inputs hold that key, the newest wins and the rest are skipped.
struct Source {
    virtual ~Source() = default;
    virtual bool valid() const = 0;
    virtual const Entry& entry() const = 0;
    virtual void next() = 0;
};

struct VectorSource : Source {
    std::vector<Entry> v;
    std::size_t i = 0;
    bool valid() const override { return i < v.size(); }
    const Entry& entry() const override { return v[i]; }
    void next() override { ++i; }
};

struct TableSource : Source {
    SSTable::Iterator it;
    TableSource(TablePtr t, const std::string& start) : it(std::move(t)) {
        if (start.empty()) it.seek_to_first(); else it.seek(start);
    }
    bool valid() const override { return it.valid(); }
    const Entry& entry() const override { return it.entry(); }
    void next() override { it.next(); }
};

template <typename Fn>
void merge(std::vector<std::unique_ptr<Source>>& srcs, const std::string& end, Fn&& emit) {
    for (;;) {
        int best = -1;
        for (int i = 0; i < static_cast<int>(srcs.size()); ++i) {
            if (!srcs[i]->valid()) continue;
            if (best < 0 || srcs[i]->entry().key < srcs[best]->entry().key) best = i;
        }
        if (best < 0) return;
        const std::string key = srcs[best]->entry().key;
        if (!end.empty() && key >= end) return;
        if (!emit(srcs[best]->entry())) return;
        for (auto& s : srcs)
            while (s->valid() && s->entry().key == key) s->next();
    }
}

}  // namespace

// ============================================================================

struct DB::Impl {
    std::string dir;
    Options opts;
    BlockCache cache;
    explicit Impl(Options o) : opts(o), cache(o.block_cache_bytes) {}

    std::mutex mu;
    std::condition_variable work_cv;  // wakes the background thread
    std::condition_variable done_cv;  // wakes writers waiting for room / wait_idle
    std::shared_ptr<MemTable> mem;
    std::shared_ptr<MemTable> imm;    // being flushed
    VersionPtr version = std::make_shared<Version>();
    std::uint64_t next_file = 1;
    bool stop = false;
    bool busy = false;
    bool crashed = false;
    Stats stats;
    std::exception_ptr bg_error;
    std::thread bg;

    std::uint64_t new_file_number() { return next_file++; }

    std::shared_ptr<MemTable> new_memtable() {
        auto m = std::make_shared<MemTable>();
        m->wal_number = new_file_number();
        m->wal = std::make_unique<WalWriter>(file_name(dir, m->wal_number, "log"), opts.sync_writes);
        return m;
    }

    // ---- manifest: which tables are live. Written to a temp file then
    // renamed, so after a crash we see either the old or the new list.
    void write_manifest(const Version& v) {
        const std::string tmp = (fs::path(dir) / "MANIFEST.tmp").string();
        {
            std::ofstream out(tmp, std::ios::trunc);
            out << "next_file " << next_file << "\n";
            for (auto& t : v.l0) out << "L0 " << t->file_number() << "\n";
            for (auto& t : v.l1) out << "L1 " << t->file_number() << "\n";
            out.flush();
            if (!out) throw std::runtime_error("manifest write failed");
        }
        fs::rename(tmp, fs::path(dir) / "MANIFEST");
    }

    void load_manifest() {
        std::ifstream in(fs::path(dir) / "MANIFEST");
        if (!in) return;
        auto v = std::make_shared<Version>();
        std::string tag;
        std::uint64_t n;
        while (in >> tag >> n) {
            if (tag == "next_file") next_file = n;
            else if (tag == "L0") v->l0.push_back(SSTable::open(file_name(dir, n, "sst"), n, &cache));
            else if (tag == "L1") v->l1.push_back(SSTable::open(file_name(dir, n, "sst"), n, &cache));
        }
        version = v;
    }

    // ---- flush: write an immutable memtable out as one L0 table
    TablePtr write_table(const MemTable& m, std::uint64_t number) {
        SSTableWriter w(file_name(dir, number, "sst"), opts.block_bytes);
        for (auto* n = m.list.first(); n; n = n->next[0]) w.add(Entry{n->key, n->value, n->tombstone});
        w.finish();
        return SSTable::open(file_name(dir, number, "sst"), number, &cache);
    }

    void flush_imm() {
        std::shared_ptr<MemTable> m;
        std::uint64_t number;
        {
            std::lock_guard lk(mu);
            m = imm;
            number = new_file_number();
        }
        TablePtr t = write_table(*m, number);  // slow part, no lock held
        std::lock_guard lk(mu);
        auto v = std::make_shared<Version>(*version);
        v->l0.insert(v->l0.begin(), t);
        write_manifest(*v);
        version = v;
        imm.reset();
        // The data is now in an SSTable recorded in the manifest, so its log can go.
        std::error_code ec;
        fs::remove(file_name(dir, m->wal_number, "log"), ec);
        ++stats.flushes;
        stats.bytes_flushed += t->file_size();
    }

    // ---- compaction: merge every L0 table with the L1 tables they overlap
    // into new non-overlapping L1 tables. L1 is the bottom level, so
    // tombstones can be dropped here: nothing older exists below them.
    void compact() {
        VersionPtr base;
        {
            std::lock_guard lk(mu);
            base = version;
        }
        if (base->l0.empty()) return;
        std::string lo = base->l0[0]->smallest(), hi = base->l0[0]->largest();
        for (auto& t : base->l0) {
            lo = std::min(lo, t->smallest());
            hi = std::max(hi, t->largest());
        }
        std::vector<TablePtr> l1_in, l1_keep;
        for (auto& t : base->l1)
            (t->largest() < lo || t->smallest() > hi ? l1_keep : l1_in).push_back(t);

        std::vector<std::unique_ptr<Source>> srcs;
        for (auto& t : base->l0) srcs.push_back(std::make_unique<TableSource>(t, ""));  // newest first
        for (auto& t : l1_in) srcs.push_back(std::make_unique<TableSource>(t, ""));

        std::vector<TablePtr> outputs;
        std::unique_ptr<SSTableWriter> w;
        std::uint64_t number = 0;
        auto finish_output = [&] {
            if (!w) return;
            if (w->count() > 0) {
                stats_add_compacted(w->finish());
                outputs.push_back(SSTable::open(file_name(dir, number, "sst"), number, &cache));
            }
            w.reset();
        };
        merge(srcs, "", [&](const Entry& e) {
            if (e.tombstone) return true;  // bottom level: drop deletes
            if (!w) {
                {
                    std::lock_guard lk(mu);
                    number = new_file_number();
                }
                w = std::make_unique<SSTableWriter>(file_name(dir, number, "sst"), opts.block_bytes);
            }
            w->add(e);
            if (w->estimated_size() >= opts.target_file_bytes) finish_output();
            return true;
        });
        finish_output();

        std::lock_guard lk(mu);
        auto v = std::make_shared<Version>();
        // Flushes may have added new L0 tables while we worked; keep those.
        for (auto& t : version->l0)
            if (std::find(base->l0.begin(), base->l0.end(), t) == base->l0.end()) v->l0.push_back(t);
        v->l1 = l1_keep;
        v->l1.insert(v->l1.end(), outputs.begin(), outputs.end());
        std::sort(v->l1.begin(), v->l1.end(), [](const TablePtr& a, const TablePtr& b) { return a->smallest() < b->smallest(); });
        write_manifest(*v);
        version = v;
        for (auto& t : base->l0) t->mark_obsolete();  // deleted when the last reader lets go
        for (auto& t : l1_in) t->mark_obsolete();
        ++stats.compactions;
    }

    void stats_add_compacted(std::uint64_t bytes) {
        std::lock_guard lk(mu);
        stats.bytes_compacted += bytes;
    }

    bool needs_compaction() const { return version->l0.size() >= opts.l0_compaction_trigger; }

    void background() {
        std::unique_lock lk(mu);
        for (;;) {
            work_cv.wait(lk, [&] { return stop || imm || needs_compaction(); });
            if (stop && !imm) return;
            busy = true;
            const bool do_flush = imm != nullptr;
            lk.unlock();
            try {
                if (do_flush) flush_imm();  // flushing first keeps writers from stalling
                else compact();
            } catch (...) {
                lk.lock();
                bg_error = std::current_exception();
                busy = false;
                done_cv.notify_all();
                return;
            }
            lk.lock();
            busy = false;
            done_cv.notify_all();
        }
    }

    void check_bg_error() {
        if (bg_error) std::rethrow_exception(bg_error);
    }

    // Called with mu held. Swap a full memtable out for a fresh one.
    void make_room(std::unique_lock<std::mutex>& lk) {
        if (mem->bytes < opts.memtable_bytes) return;
        // Write stall: the previous memtable is still being flushed.
        done_cv.wait(lk, [&] { return !imm || bg_error; });
        check_bg_error();
        mem->wal->close();
        imm = mem;
        mem = new_memtable();
        work_cv.notify_one();
    }

    void write(const std::string& key, const std::string& value, bool tombstone) {
        std::unique_lock lk(mu);
        check_bg_error();
        make_room(lk);
        mem->wal->append(tombstone, key, value);  // 1. durable log
        mem->bytes += mem->list.put(key, value, tombstone);  // 2. memtable
        stats.user_bytes += key.size() + value.size();
    }
};

// ============================================================================

DB::DB(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

std::unique_ptr<DB> DB::open(const std::string& dir, Options opts) {
    fs::create_directories(dir);
    auto im = std::make_unique<Impl>(opts);
    im->dir = dir;
    im->load_manifest();

    // Recovery: replay every log, oldest first, into one memtable, then
    // write it out as an SSTable so the old logs can be deleted.
    std::vector<std::pair<std::uint64_t, fs::path>> logs;
    for (auto& f : fs::directory_iterator(dir)) {
        if (f.path().extension() == ".log") logs.push_back({std::stoull(f.path().stem().string()), f.path()});
        if (f.path().extension() == ".tmp") fs::remove(f.path());  // half-written leftovers
    }
    std::sort(logs.begin(), logs.end());
    for (auto& [n, _] : logs) im->next_file = std::max(im->next_file, n + 1);
    for (auto& t : im->version->l0) im->next_file = std::max(im->next_file, t->file_number() + 1);
    for (auto& t : im->version->l1) im->next_file = std::max(im->next_file, t->file_number() + 1);

    MemTable recovered;
    for (auto& [n, path] : logs) {
        wal_replay(path.string(), [&](bool tomb, std::string k, std::string v) {
            recovered.bytes += recovered.list.put(k, v, tomb);
        });
    }
    if (recovered.list.size() > 0) {
        const std::uint64_t number = im->new_file_number();
        TablePtr t = im->write_table(recovered, number);
        auto v = std::make_shared<Version>(*im->version);
        v->l0.insert(v->l0.begin(), t);
        im->version = v;
    }
    im->write_manifest(*im->version);
    for (auto& [n, path] : logs) fs::remove(path);

    im->mem = im->new_memtable();
    Impl* raw = im.get();
    im->bg = std::thread([raw] { raw->background(); });
    return std::unique_ptr<DB>(new DB(std::move(im)));
}

DB::~DB() {
    {
        std::lock_guard lk(impl_->mu);
        impl_->stop = true;
    }
    impl_->work_cv.notify_all();
    if (impl_->bg.joinable()) impl_->bg.join();
    if (impl_->mem && impl_->mem->wal) impl_->mem->wal->close();
}

void DB::simulate_crash() {
    {
        std::lock_guard lk(impl_->mu);
        impl_->stop = true;
        impl_->crashed = true;
    }
    impl_->work_cv.notify_all();
    if (impl_->bg.joinable()) impl_->bg.join();
    impl_->mem->wal->close();  // only releases the handle; the memtable is lost
    impl_->mem.reset();
    impl_->version = std::make_shared<Version>();  // drop file handles
}

void DB::put(const std::string& key, const std::string& value) { impl_->write(key, value, false); }
void DB::del(const std::string& key) { impl_->write(key, "", true); }

std::optional<std::string> DB::get(const std::string& key) {
    std::shared_ptr<MemTable> imm;
    VersionPtr v;
    {
        std::lock_guard lk(impl_->mu);
        if (auto* n = impl_->mem->list.find(key)) {
            if (n->tombstone) return std::nullopt;
            return n->value;
        }
        imm = impl_->imm;
        v = impl_->version;
    }
    // Everything below is immutable, so it is searched without the lock.
    if (imm) {
        if (auto* n = imm->list.find(key)) {
            if (n->tombstone) return std::nullopt;
            return n->value;
        }
    }
    for (auto& t : v->l0) {  // newest first: the first hit is the latest value
        if (auto e = t->get(key)) {
            if (e->tombstone) return std::nullopt;
            return e->value;
        }
    }
    // L1 tables don't overlap: binary search for the only candidate.
    auto it = std::lower_bound(v->l1.begin(), v->l1.end(), key,
                               [](const TablePtr& t, const std::string& k) { return t->largest() < k; });
    if (it != v->l1.end()) {
        if (auto e = (*it)->get(key)) {
            if (e->tombstone) return std::nullopt;
            return e->value;
        }
    }
    return std::nullopt;
}

void DB::scan(const std::string& start, const std::string& end,
              const std::function<bool(const std::string&, const std::string&)>& fn) {
    std::vector<std::unique_ptr<Source>> srcs;
    std::shared_ptr<MemTable> imm;
    VersionPtr v;
    {
        std::lock_guard lk(impl_->mu);
        // The live memtable keeps changing, so copy the requested range.
        auto mem = std::make_unique<VectorSource>();
        for (auto* n = impl_->mem->list.lower_bound(start); n && (end.empty() || n->key < end); n = n->next[0])
            mem->v.push_back(Entry{n->key, n->value, n->tombstone});
        srcs.push_back(std::move(mem));
        imm = impl_->imm;
        v = impl_->version;
    }
    if (imm) {
        auto s = std::make_unique<VectorSource>();
        for (auto* n = imm->list.lower_bound(start); n && (end.empty() || n->key < end); n = n->next[0])
            s->v.push_back(Entry{n->key, n->value, n->tombstone});
        srcs.push_back(std::move(s));
    }
    for (auto& t : v->l0) srcs.push_back(std::make_unique<TableSource>(t, start));
    for (auto& t : v->l1)
        if (t->largest() >= start && (end.empty() || t->smallest() < end))
            srcs.push_back(std::make_unique<TableSource>(t, start));
    merge(srcs, end, [&](const Entry& e) { return e.tombstone ? true : fn(e.key, e.value); });
}

void DB::flush() {
    std::unique_lock lk(impl_->mu);
    if (impl_->mem->bytes == 0) return;
    impl_->done_cv.wait(lk, [&] { return !impl_->imm || impl_->bg_error; });
    impl_->check_bg_error();
    impl_->mem->wal->close();
    impl_->imm = impl_->mem;
    impl_->mem = impl_->new_memtable();
    impl_->work_cv.notify_one();
}

void DB::wait_idle() {
    std::unique_lock lk(impl_->mu);
    impl_->done_cv.wait(lk, [&] {
        return impl_->bg_error || (!impl_->imm && !impl_->busy && !impl_->needs_compaction());
    });
    impl_->check_bg_error();
}

Stats DB::stats() {
    std::lock_guard lk(impl_->mu);
    Stats s = impl_->stats;
    s.l0_files = impl_->version->l0.size();
    s.l1_files = impl_->version->l1.size();
    for (auto& t : impl_->version->l0) s.bloom_skips += t->bloom_skips;
    for (auto& t : impl_->version->l1) s.bloom_skips += t->bloom_skips;
    s.cache_hits = impl_->cache.hits();
    s.cache_misses = impl_->cache.misses();
    return s;
}

}  // namespace lsm
