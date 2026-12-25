#include "ring_buffer.hpp"
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <chrono>
#include <iostream>

int main() {
    const char* shm_name = "/trading_shm_test";
    int fd = shm_open(shm_name, O_CREAT | O_RDWR, 0666);
    if (fd < 0) { perror("shm_open"); return 1; }

    if (ftruncate(fd, sizeof(SharedRingBuffer)) < 0) { perror("ftruncate"); return 1; }

    void* ptr = mmap(nullptr, sizeof(SharedRingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) { perror("mmap"); return 1; }

    // Construct the ring buffer right inside the shared RAM
    auto* ring = new (ptr) SharedRingBuffer();

    std::cout << "[Producer] Ready. Sending 1,000,000 ticks...\n";
    constexpr uint64_t TOTAL = 1'000'000;

    for (uint64_t i = 1; i <= TOTAL; ++i) {
        auto now = std::chrono::steady_clock::now().time_since_epoch();
        MarketTick tick{};
        tick.timestamp_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
        tick.symbol_id = 1;
        tick.quantity = 50;
        tick.price = 24500.0 + (i % 100) * 0.05;
        tick.sequence = i;

        while (!ring->try_push(tick)) {
            // Busy-spin until consumer frees a slot
        }
    }

    std::cout << "[Producer] Done sending " << TOTAL << " ticks.\n";
    munmap(ptr, sizeof(SharedRingBuffer));
    close(fd);
    return 0;
}
