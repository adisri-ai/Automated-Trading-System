#include "ring_buffer.hpp"
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <chrono>
#include <iostream>

int main() {
    // Open our custom Linux kernel character device
    int fd = open("/dev/trading_shm", O_RDWR);
    if (fd < 0) { perror("open /dev/trading_shm"); return 1; }

    // Map the kernel-allocated 64 KB pages directly into user space
    void* ptr = mmap(nullptr, sizeof(SharedRingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) { perror("mmap"); return 1; }

    // Construct the lock-free ring buffer directly inside kernel RAM
    auto* ring = new (ptr) SharedRingBuffer();

    std::cout << "[Producer-KMOD] Ready on /dev/trading_shm. Sending 1,000,000 ticks...\n";
    constexpr uint64_t TOTAL = 1'000'000;

    for (uint64_t i = 1; i <= TOTAL; ++i) {
        auto now = std::chrono::steady_clock::now().time_since_epoch();
        MarketTick tick{};
        tick.timestamp_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
        tick.symbol_id = 1;
        tick.quantity = 50;
        tick.price = 24500.0 + (i % 100) * 0.05;
        tick.sequence = i;

        while (!ring->try_push(tick)) {}
    }

    std::cout << "[Producer-KMOD] Done sending " << TOTAL << " ticks.\n";
    munmap(ptr, sizeof(SharedRingBuffer));
    close(fd);
    return 0;
}
