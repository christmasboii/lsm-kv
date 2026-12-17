// Tests: basic ops, flush + compaction correctness against std::map,
// crash recovery from the WAL, torn-write handling, scans, concurrency.
#include <atomic>
#include <cstdio>
#include <filesystem>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "../src/bloom.hpp"
#include "../src/skiplist.hpp"
#include "lsm/db.hpp"

namespace fs = std::filesystem;
using namespace lsm;

static int g_failed = 0, g_passed = 0;
#define CHECK(c) do { if (c) ++g_passed; else { ++g_failed; std::printf("  FAIL %s:%d  %s\n", __FILE__, __LINE__, #c); } } while (0)

struct TempDir {
    fs::path p;
    explicit TempDir(const char* name) : p(fs::temp_directory_path() / (std::string("lsmtest_") + name)) {
        fs::remove_all(p);
    }
    ~TempDir() { std::error_code ec; fs::remove_all(p, ec); }
    std::string str() const { return p.string(); }
};

static Options small_opts() {
    Options o;
    o.memtable_bytes = 16 << 10;  // tiny, to force many flushes and compactions
    o.block_bytes = 512;
    o.l0_compaction_trigger = 3;
    o.target_file_bytes = 32 << 10;
    return o;
}

static std::string key(int i) {
    char b[16];
    std::snprintf(b, sizeof b, "key%08d", i);
    return b;
}

static void test_skiplist_and_bloom() {
    SkipList s;
    s.put("b", "2", false);
    s.put("a", "1", false);
    s.put("c", "3", false);
    s.put("b", "22", false);
    CHECK(s.size() == 3);
    CHECK(s.find("b")->value == "22");
    CHECK(s.first()->key == "a");
    CHECK(s.lower_bound("bb")->key == "c");

    std::vector<std::string> keys;
    for (int i = 0; i < 10000; ++i) keys.push_back(key(i));
    std::string f = BloomFilter::build(keys);
    bool all_present = true;
    for (auto& k : keys) all_present &= BloomFilter::may_contain(f, k);
    CHECK(all_present);  // no false negatives, ever
    int fp = 0;
    for (int i = 10000; i < 20000; ++i) fp += BloomFilter::may_contain(f, key(i));
    std::printf("  bloom false-positive rate: %.2f%%\n", fp / 100.0);
    CHECK(fp < 300);  // ~1% expected, allow up to 3%
}

static void test_basic_put_get_delete() {
    TempDir d("basic");
    auto db = DB::open(d.str());
    db->put("hello", "world");
    db->put("a", "1");
    CHECK(db->get("hello") == "world");
    db->put("hello", "there");
    CHECK(db->get("hello") == "there");
    db->del("hello");
    CHECK(!db->get("hello").has_value());
    CHECK(!db->get("missing").has_value());
}

static void test_matches_std_map_through_flushes_and_compactions() {
    TempDir d("model");
    std::map<std::string, std::string> model;
    {
        auto db = DB::open(d.str(), small_opts());
        std::mt19937 rng(1);
        for (int i = 0; i < 20000; ++i) {
            std::string k = key(static_cast<int>(rng() % 3000));
            if (rng() % 5 == 0) {
                db->del(k);
                model.erase(k);
            } else {
                std::string v = "v" + std::to_string(i) + std::string(rng() % 40, 'x');
                db->put(k, v);
                model[k] = v;
            }
        }
        db->wait_idle();
        Stats s = db->stats();
        std::printf("  flushes=%llu compactions=%llu L0=%zu L1=%zu\n", (unsigned long long)s.flushes,
                    (unsigned long long)s.compactions, s.l0_files, s.l1_files);
        CHECK(s.flushes > 5);
        CHECK(s.compactions > 0);
        bool same = true;
        for (int i = 0; i < 3000; ++i) {
            auto got = db->get(key(i));
            auto it = model.find(key(i));
            same &= (it == model.end()) ? !got.has_value() : (got && *got == it->second);
        }
        CHECK(same);
    }
    // Reopen: everything must come back from SSTables + WAL.
    auto db = DB::open(d.str(), small_opts());
    bool same = true;
    for (auto& [k, v] : model) same &= db->get(k) == v;
    CHECK(same);
    std::size_t n = 0;
    bool ordered = true;
    std::string prev;
    db->scan("", "", [&](const std::string& k, const std::string& v) {
        ordered &= k > prev && model.count(k) && model[k] == v;
        prev = k;
        ++n;
        return true;
    });
    CHECK(ordered);
    CHECK(n == model.size());
}

static void test_scan_range_and_shadowing() {
    TempDir d("scan");
    auto db = DB::open(d.str(), small_opts());
    for (int i = 0; i < 100; ++i) db->put(key(i), "old");
    db->flush();
    db->wait_idle();
    for (int i = 0; i < 100; i += 2) db->put(key(i), "new");  // newer values in memtable
    db->del(key(11));
    std::vector<std::pair<std::string, std::string>> got;
    db->scan(key(10), key(15), [&](const std::string& k, const std::string& v) {
        got.push_back({k, v});
        return true;
    });
    CHECK(got.size() == 4);  // 10, 12, 13, 14 (11 deleted)
    CHECK(got[0].first == key(10) && got[0].second == "new");
    CHECK(got[1].first == key(12));
    CHECK(got[2].second == "old");
}

static void test_crash_recovery_from_wal() {
    TempDir d("crash");
    {
        auto db = DB::open(d.str());
        for (int i = 0; i < 1000; ++i) db->put(key(i), "value" + std::to_string(i));
        db->del(key(5));
        db->simulate_crash();  // memtable never written to an SSTable
    }
    auto db = DB::open(d.str());
    bool ok = true;
    for (int i = 0; i < 1000; ++i) ok &= (i == 5) ? !db->get(key(i)) : db->get(key(i)) == "value" + std::to_string(i);
    CHECK(ok);
}

static void test_torn_wal_tail_is_ignored() {
    TempDir d("torn");
    {
        auto db = DB::open(d.str());
        for (int i = 0; i < 10; ++i) db->put(key(i), "v");
        db->simulate_crash();
    }
    // Chop the last few bytes off the log, as if power failed mid-append.
    for (auto& f : fs::directory_iterator(d.p))
        if (f.path().extension() == ".log" && fs::file_size(f.path()) > 0)
            fs::resize_file(f.path(), fs::file_size(f.path()) - 3);
    auto db = DB::open(d.str());
    int found = 0;
    for (int i = 0; i < 10; ++i) found += db->get(key(i)).has_value();
    CHECK(found == 9);  // the torn last record is dropped, the rest survive
}

static void test_concurrent_writers_and_readers() {
    TempDir d("concurrent");
    auto db = DB::open(d.str(), small_opts());
    constexpr int kThreads = 4, kPer = 3000;
    std::atomic<bool> bad{false};
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t) {
        ts.emplace_back([&, t] {
            for (int i = 0; i < kPer; ++i) {
                std::string k = "t" + std::to_string(t) + "_" + key(i);
                db->put(k, k);
                if (i % 7 == 0) {
                    auto v = db->get("t" + std::to_string(t) + "_" + key(i / 2));
                    if (!v || *v != "t" + std::to_string(t) + "_" + key(i / 2)) bad = true;
                }
            }
        });
    }
    for (auto& th : ts) th.join();
    db->wait_idle();
    CHECK(!bad);
    int found = 0;
    for (int t = 0; t < kThreads; ++t)
        for (int i = 0; i < kPer; i += 50) found += db->get("t" + std::to_string(t) + "_" + key(i)).has_value();
    CHECK(found == kThreads * (kPer / 50));
}

int main() {
    struct { const char* name; void (*fn)(); } tests[] = {
        {"skiplist_and_bloom", test_skiplist_and_bloom},
        {"basic_put_get_delete", test_basic_put_get_delete},
        {"matches_std_map_through_flushes_and_compactions", test_matches_std_map_through_flushes_and_compactions},
        {"scan_range_and_shadowing", test_scan_range_and_shadowing},
        {"crash_recovery_from_wal", test_crash_recovery_from_wal},
        {"torn_wal_tail_is_ignored", test_torn_wal_tail_is_ignored},
        {"concurrent_writers_and_readers", test_concurrent_writers_and_readers},
    };
    for (auto& t : tests) {
        int before = g_failed;
        t.fn();
        std::printf("%s %s\n", g_failed == before ? "[ ok ]" : "[FAIL]", t.name);
    }
    std::printf("\n%d checks passed, %d failed\n", g_passed, g_failed);
    return g_failed == 0 ? 0 : 1;
}
