// db_bench-style benchmark: sequential and random writes, random reads of
// present and absent keys, and a range scan.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <random>
#include <string>

#include "lsm/db.hpp"

using namespace lsm;
using Clock = std::chrono::steady_clock;

static std::string key(std::uint64_t i) {
    char b[24];
    std::snprintf(b, sizeof b, "%016llu", static_cast<unsigned long long>(i));
    return b;
}

template <typename F>
static void run(const char* name, std::size_t n, F&& f) {
    auto t0 = Clock::now();
    f();
    double s = std::chrono::duration<double>(Clock::now() - t0).count();
    std::printf("%-22s %9zu ops  %8.0f ops/s  %7.2f us/op\n", name, n, n / s, s * 1e6 / n);
}

int main(int argc, char** argv) {
    const std::size_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 500000;
    const auto dir = (std::filesystem::temp_directory_path() / "lsm_bench").string();
    std::filesystem::remove_all(dir);
    const std::string value(100, 'v');
    std::mt19937_64 rng(42);

    auto db = DB::open(dir);
    run("fillseq", n, [&] { for (std::size_t i = 0; i < n; ++i) db->put(key(i), value); });
    run("fillrandom (overwrite)", n, [&] { for (std::size_t i = 0; i < n; ++i) db->put(key(rng() % n), value); });
    db->wait_idle();
    run("readrandom (present)", n, [&] {
        std::size_t found = 0;
        for (std::size_t i = 0; i < n; ++i) found += db->get(key(rng() % n)).has_value();
        if (found != n) std::printf("  missing keys: %zu\n", n - found);
    });
    run("readmissing (bloom)", n, [&] { for (std::size_t i = 0; i < n; ++i) db->get(key(n + rng() % n)); });
    std::size_t scanned = 0;
    run("scan 10k-key ranges", 100, [&] {
        for (int r = 0; r < 100; ++r) {
            std::size_t start = rng() % (n > 10000 ? n - 10000 : 1);
            db->scan(key(start), key(start + 10000), [&](const std::string&, const std::string&) { ++scanned; return true; });
        }
    });

    Stats s = db->stats();
    std::printf("\nflushes %llu, compactions %llu, L0 files %zu, L1 files %zu\n",
                (unsigned long long)s.flushes, (unsigned long long)s.compactions, s.l0_files, s.l1_files);
    std::printf("write amplification %.2fx (bytes written to SSTables / bytes written by user)\n",
                double(s.bytes_flushed + s.bytes_compacted) / double(s.user_bytes));
    std::printf("bloom filter skipped %llu table reads\n", (unsigned long long)s.bloom_skips);
    std::printf("block cache hit rate %.1f%%\n", 100.0 * s.cache_hits / double(std::max<std::uint64_t>(1, s.cache_hits + s.cache_misses)));
    db.reset();
    std::filesystem::remove_all(dir);
}
