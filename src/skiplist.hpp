#pragma once
#include <array>
#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace lsm {

// Skiplist used as the in-memory table (memtable).
//
// A skiplist is a sorted linked list with extra "express lane" pointers:
// each node gets a random height, level i links skip ~2^i nodes. Search,
// insert and ordered iteration are O(log n) expected, like a balanced tree,
// but the code is much simpler (no rotations) and it is the structure
// LevelDB, RocksDB and Redis sorted sets use.
//
// Entries are never removed: a delete inserts a tombstone, because the key
// may still exist in an older SSTable and the tombstone must shadow it.
class SkipList {
public:
    static constexpr int kMaxHeight = 16;

    struct Node {
        std::string key;
        std::string value;
        bool tombstone = false;
        int height = 1;
        std::array<Node*, kMaxHeight> next{};
    };

    SkipList() : head_(std::make_unique<Node>()), rng_(0xC0FFEE) { head_->height = kMaxHeight; }

    // Insert or overwrite. Returns the change in approximate memory use.
    std::size_t put(const std::string& key, const std::string& value, bool tombstone) {
        std::array<Node*, kMaxHeight> prev{};
        Node* x = head_.get();
        for (int level = height_ - 1; level >= 0; --level) {
            while (x->next[level] && x->next[level]->key < key) x = x->next[level];
            prev[level] = x;
        }
        Node* found = x->next[0];
        if (found && found->key == key) {
            std::size_t old = found->value.size();
            found->value = value;
            found->tombstone = tombstone;
            return value.size() > old ? value.size() - old : 0;
        }
        const int h = random_height();
        if (h > height_) {
            for (int level = height_; level < h; ++level) prev[level] = head_.get();
            height_ = h;
        }
        nodes_.push_back(std::make_unique<Node>());
        Node* n = nodes_.back().get();
        n->key = key;
        n->value = value;
        n->tombstone = tombstone;
        n->height = h;
        for (int level = 0; level < h; ++level) {
            n->next[level] = prev[level]->next[level];
            prev[level]->next[level] = n;
        }
        ++size_;
        return key.size() + value.size() + sizeof(Node);
    }

    const Node* find(const std::string& key) const {
        const Node* n = lower_bound(key);
        return (n && n->key == key) ? n : nullptr;
    }

    // First node with key >= target.
    const Node* lower_bound(const std::string& target) const {
        const Node* x = head_.get();
        for (int level = height_ - 1; level >= 0; --level)
            while (x->next[level] && x->next[level]->key < target) x = x->next[level];
        return x->next[0];
    }

    const Node* first() const { return head_->next[0]; }
    std::size_t size() const { return size_; }

private:
    int random_height() {
        int h = 1;
        while (h < kMaxHeight && (rng_() & 3) == 0) ++h;  // p = 1/4 per extra level
        return h;
    }

    std::unique_ptr<Node> head_;
    std::vector<std::unique_ptr<Node>> nodes_;
    int height_ = 1;
    std::size_t size_ = 0;
    std::mt19937 rng_;
};

}  // namespace lsm
