#!/usr/bin/env bash
set -e

KERNEL_SRC="${KERNEL_SRC:-$HOME/kernel_dev/WSL2-Linux-Kernel}"
KVER="$(uname -r)"
BUILD_LINK="/lib/modules/$KVER/build"

echo "=== 1. Checking WSL2 kernel build symlink ==="
if [ ! -e "$BUILD_LINK" ]; then
    sudo mkdir -p "/lib/modules/$KVER"
    sudo ln -sf "$KERNEL_SRC" "$BUILD_LINK"
    echo "Created symlink: $BUILD_LINK -> $KERNEL_SRC"
fi

echo "=== 2. Building & loading kernel module (/dev/trading_shm) ==="
cd kernel_mod
KBUILD_MODPOST_WARN=1 make
if ! lsmod | grep -q "^trading_shm"; then
    sudo insmod trading_shm.ko
fi
ls -la /dev/trading_shm
cd ..

echo "=== 3. Compiling C++ producer & consumer ==="
cd shm_ipc
g++ -O3 -std=c++17 producer_kmod.cpp -o producer_kmod
g++ -O3 -std=c++17 consumer_kmod.cpp -o consumer_kmod

echo "=== 4. Running C++ -> Kernel SHM -> C++ benchmark (pinned cores 0 & 1) ==="
taskset -c 0 ./producer_kmod &
taskset -c 1 ./consumer_kmod
wait

echo "=== 5. Running C++ -> Kernel SHM -> Python benchmark (pinned cores 0 & 1) ==="
taskset -c 0 ./producer_kmod &
taskset -c 1 python3 shm_reader.py
wait

echo "=== Done! Recent kernel logs: ==="
dmesg | grep trading_shm | tail -n 10
