#pragma once
#include <algorithm>
#include <cmath>
#include <string>
#include <string_view>
#include <vector>

#include "util.hpp"

namespace lsm {

// Bloom filter: a bit array that answers "definitely not present" or
// "maybe present". Each SSTable stores one, so a Get for a missing key can
// skip reading that file from disk. With 10 bits per key and k = 7 hash
// functions the false-positive rate is about 1%.
//
// The k positions come from two hashes (h1 + i*h2), the Kirsch-Mitzenmacher
// trick, which is as good as k independent hashes and much cheaper.
class BloomFilter {
public:
    static std::string build(const std::vector<std::string>& keys, int bits_per_key = 10) {
        const std::size_t n = std::max<std::size_t>(keys.size(), 1);
        std::size_t bits = std::max<std::size_t>(64, n * bits_per_key);
        const std::size_t bytes = (bits + 7) / 8;
        bits = bytes * 8;
        int k = static_cast<int>(std::round(bits_per_key * 0.69));  // ln 2 * bits/key is optimal
        k = std::clamp(k, 1, 30);
        std::string out(bytes, '\0');
        for (const auto& key : keys) {
            std::uint64_t h1 = hash64(key), h2 = hash64(key, 0x9e3779b97f4a7c15ULL) | 1;
            for (int i = 0; i < k; ++i) {
                std::size_t bit = (h1 + std::uint64_t(i) * h2) % bits;
                out[bit / 8] = static_cast<char>(out[bit / 8] | (1 << (bit % 8)));
            }
        }
        out.push_back(static_cast<char>(k));  // last byte stores k
        return out;
    }

    static bool may_contain(std::string_view filter, std::string_view key) {
        if (filter.size() < 2) return true;
        const int k = static_cast<unsigned char>(filter.back());
        const std::size_t bits = (filter.size() - 1) * 8;
        std::uint64_t h1 = hash64(key), h2 = hash64(key, 0x9e3779b97f4a7c15ULL) | 1;
        for (int i = 0; i < k; ++i) {
            std::size_t bit = (h1 + std::uint64_t(i) * h2) % bits;
            if (!(static_cast<unsigned char>(filter[bit / 8]) & (1 << (bit % 8)))) return false;
        }
        return true;
    }
};

}  // namespace lsm
