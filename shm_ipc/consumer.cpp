#include "ring_buffer.hpp"
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <chrono>
#include <iostream>
#include <vector>
#include <algorithm>

int main() {
    const char* shm_name = "/trading_shm_test";
    int fd = shm_open(shm_name, O_RDWR, 0666);
    if (fd < 0) { perror("shm_open (run producer first)"); return 1; }

    void* ptr = mmap(nullptr, sizeof(SharedRingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) { perror("mmap"); return 1; }

    auto* ring = reinterpret_cast<SharedRingBuffer*>(ptr);
    constexpr uint64_t TOTAL = 1'000'000;
    std::vector<uint64_t> latencies;
    latencies.reserve(TOTAL);

    std::cout << "[Consumer] Listening...\n";
    MarketTick tick{};
    uint64_t received = 0;

    while (received < TOTAL) {
        if (ring->try_pop(tick)) {
            auto now = std::chrono::steady_clock::now().time_since_epoch();
            uint64_t now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
            latencies.push_back(now_ns - tick.timestamp_ns);
            ++received;
        }
    }

    std::sort(latencies.begin(), latencies.end());
    std::cout << "[Consumer] Received " << received << " ticks!\n"
              << "  p50  latency: " << latencies[TOTAL * 0.50] << " ns\n"
              << "  p99  latency: " << latencies[TOTAL * 0.99] << " ns\n"
              << "  p99.9 latency: " << latencies[static_cast<size_t>(TOTAL * 0.999)] << " ns\n";

    munmap(ptr, sizeof(SharedRingBuffer));
    close(fd);
    shm_unlink(shm_name); // Clean up the shared memory object
    return 0;
}
