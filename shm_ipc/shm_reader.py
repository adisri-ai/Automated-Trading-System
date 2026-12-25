import mmap
import os
import struct
import time

DEVICE_PATH = "/dev/trading_shm"
RING_CAPACITY = 1024
RING_MASK = RING_CAPACITY - 1

# Must match C++ SharedRingBuffer layout (alignas(64))
WRITE_IDX_OFFSET = 0
READ_IDX_OFFSET = 64
BUFFER_OFFSET = 128

# Must match C++ MarketTick layout (little-endian, 32 bytes):
# uint64 timestamp_ns, uint32 symbol_id, uint32 quantity, double price, uint64 sequence
TICK_FORMAT = "<QII dQ".replace(" ", "")
TICK_SIZE = struct.calcsize(TICK_FORMAT)
TOTAL_SIZE = BUFFER_OFFSET + (RING_CAPACITY * TICK_SIZE)


class KernelRingBuffer:
    def __init__(self, device_path: str = DEVICE_PATH):
        self.fd = os.open(device_path, os.O_RDWR)
        self.mm = mmap.mmap(self.fd, TOTAL_SIZE, mmap.MAP_SHARED, mmap.PROT_READ | mmap.PROT_WRITE)

    def read_write_idx(self) -> int:
        return struct.unpack_from("<Q", self.mm, WRITE_IDX_OFFSET)[0]

    def read_read_idx(self) -> int:
        return struct.unpack_from("<Q", self.mm, READ_IDX_OFFSET)[0]

    def write_read_idx(self, val: int) -> None:
        struct.pack_into("<Q", self.mm, READ_IDX_OFFSET, val)

    def try_pop(self):
        r = self.read_read_idx()
        w = self.read_write_idx()
        if r == w:
            return None

        slot = r & RING_MASK
        offset = BUFFER_OFFSET + slot * TICK_SIZE
        ts_ns, symbol_id, qty, price, seq = struct.unpack_from(TICK_FORMAT, self.mm, offset)
        self.write_read_idx(r + 1)
        return {
            "timestamp_ns": ts_ns,
            "symbol_id": symbol_id,
            "quantity": qty,
            "price": price,
            "sequence": seq,
        }

    def close(self):
        self.mm.close()
        os.close(self.fd)


if __name__ == "__main__":
    rb = KernelRingBuffer()
    print(f"[Python] Connected to {DEVICE_PATH} (tick size: {TICK_SIZE} bytes, total: {TOTAL_SIZE} bytes)")
    received = 0
    last_tick = None
    start = time.perf_counter()

    try:
        while received < 1_000_000:
            tick = rb.try_pop()
            if tick is not None:
                last_tick = tick
                received += 1
    finally:
        elapsed = time.perf_counter() - start
        rb.close()

    print(f"[Python] Received {received:,} ticks in {elapsed:.3f}s ({received/elapsed:,.0f} ticks/sec)")
    print(f"[Python] Last tick: {last_tick}")
