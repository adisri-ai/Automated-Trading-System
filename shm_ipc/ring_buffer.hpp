#pragma once
#include <atomic>
#include <cstdint>
#include <cstring>

// Fixed-size market tick (32 bytes = fits 2 ticks per 64-byte CPU cache line)
struct MarketTick {
    uint64_t timestamp_ns;  // When the producer created the tick
    uint32_t symbol_id;     // e.g., 1 = NIFTY, 2 = BANKNIFTY
    uint32_t quantity;
    double   price;
    uint64_t sequence;      // Strictly increasing sequence number
};

// Must be a power of 2 so we can use fast bitwise AND (& MASK) instead of modulo (%)
constexpr size_t RING_CAPACITY = 1024;
constexpr size_t RING_MASK     = RING_CAPACITY - 1;

// The Shared Whiteboard layout sitting directly inside RAM
struct SharedRingBuffer {
    // Written ONLY by the Producer (isolated on its own 64-byte cache line)
    alignas(64) std::atomic<uint64_t> write_idx{0};

    // Written ONLY by the Consumer (isolated on its own 64-byte cache line)
    alignas(64) std::atomic<uint64_t> read_idx{0};

    // The actual circular array of ticks
    alignas(64) MarketTick buffer[RING_CAPACITY];

    // Lock-free write (returns false if buffer is full)
    bool try_push(const MarketTick& tick) {
        const uint64_t w = write_idx.load(std::memory_order_relaxed);
        const uint64_t r = read_idx.load(std::memory_order_acquire);

        if (w - r >= RING_CAPACITY) {
            return false; // Ring is full; drop or back-pressure
        }

        buffer[w & RING_MASK] = tick;
        // 'release' guarantees the tick data is visible BEFORE write_idx updates
        write_idx.store(w + 1, std::memory_order_release);
        return true;
    }

    // Lock-free read (returns false if buffer is empty)
    bool try_pop(MarketTick& out) {
        const uint64_t r = read_idx.load(std::memory_order_relaxed);
        const uint64_t w = write_idx.load(std::memory_order_acquire);

        if (r == w) {
            return false; // Nothing new to read
        }

        out = buffer[r & RING_MASK];
        // 'release' guarantees we finished reading BEFORE freeing the slot
        read_idx.store(r + 1, std::memory_order_release);
        return true;
    }
};
