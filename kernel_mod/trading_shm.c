#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/mm.h>
#include <linux/slab.h>
#include <linux/uaccess.h>

#define DEVICE_NAME "trading_shm"
#define CLASS_NAME  "trading"

// 16 pages * 4096 bytes = 64 KB (plenty for our ~32 KB SharedRingBuffer)
#define SHM_ORDER   4
#define SHM_SIZE    (PAGE_SIZE << SHM_ORDER)

static int major_number;
static struct class* shm_class = NULL;
static struct device* shm_device = NULL;
static struct page* shm_pages = NULL;
static void* shm_kaddr = NULL;

static int shm_open(struct inode* inodep, struct file* filep) {
    pr_info("trading_shm: device opened by PID %d\n", current->pid);
    return 0;
}

static int shm_release(struct inode* inodep, struct file* filep) {
    pr_info("trading_shm: device closed by PID %d\n", current->pid);
    return 0;
}

// Called when a user-space program runs mmap() on /dev/trading_shm
static int shm_mmap(struct file* filp, struct vm_area_struct* vma) {
    unsigned long size = vma->vm_end - vma->vm_start;
    unsigned long pfn = page_to_pfn(shm_pages);

    if (size > SHM_SIZE) {
        pr_err("trading_shm: requested mmap size (%lu) exceeds %lu bytes\n", size, SHM_SIZE);
        return -EINVAL;
    }

    // Map the kernel's physical RAM pages directly into user space
    if (remap_pfn_range(vma, vma->vm_start, pfn, size, vma->vm_page_prot)) {
        pr_err("trading_shm: remap_pfn_range failed\n");
        return -EAGAIN;
    }

    pr_info("trading_shm: mapped %lu bytes to user space (PID %d)\n", size, current->pid);
    return 0;
}

static struct file_operations fops = {
    .owner   = THIS_MODULE,
    .open    = shm_open,
    .release = shm_release,
    .mmap    = shm_mmap,
};

static int __init trading_shm_init(void) {
    // 1. Allocate 16 contiguous physical pages (64 KB) inside the kernel
    shm_pages = alloc_pages(GFP_KERNEL | __GFP_ZERO, SHM_ORDER);
    if (!shm_pages) {
        pr_err("trading_shm: failed to allocate kernel pages\n");
        return -ENOMEM;
    }
    shm_kaddr = page_address(shm_pages);

    // 2. Register a dynamic major number for our character device
    major_number = register_chrdev(0, DEVICE_NAME, &fops);
    if (major_number < 0) {
        __free_pages(shm_pages, SHM_ORDER);
        return major_number;
    }

    // 3. Create /dev/trading_shm automatically
    shm_class = class_create(CLASS_NAME);
    if (IS_ERR(shm_class)) {
        unregister_chrdev(major_number, DEVICE_NAME);
        __free_pages(shm_pages, SHM_ORDER);
        return PTR_ERR(shm_class);
    }

    shm_device = device_create(shm_class, NULL, MKDEV(major_number, 0), NULL, DEVICE_NAME);
    if (IS_ERR(shm_device)) {
        class_destroy(shm_class);
        unregister_chrdev(major_number, DEVICE_NAME);
        __free_pages(shm_pages, SHM_ORDER);
        return PTR_ERR(shm_device);
    }

    pr_info("trading_shm: loaded! /dev/%s ready (%lu bytes, major=%d)\n",
            DEVICE_NAME, SHM_SIZE, major_number);
    return 0;
}

static void __exit trading_shm_exit(void) {
    device_destroy(shm_class, MKDEV(major_number, 0));
    class_destroy(shm_class);
    unregister_chrdev(major_number, DEVICE_NAME);
    if (shm_pages) {
        __free_pages(shm_pages, SHM_ORDER);
    }
    pr_info("trading_shm: unloaded and memory freed.\n");
}

module_init(trading_shm_init);
module_exit(trading_shm_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("You");
MODULE_DESCRIPTION("Contiguous kernel-allocated shared memory device for HFT ring buffer");
MODULE_VERSION("0.1");
