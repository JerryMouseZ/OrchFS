#ifndef ORCHFS_KERNELFS_ASYNC_SERVER_BRIDGE_H
#define ORCHFS_KERNELFS_ASYNC_SERVER_BRIDGE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* KFS process-wide coroutine runtime and IPC server. Return errno values.
 * The Runtime starts before the device so SPDK qpairs can register worker
 * poll hooks, and stops only after the device has drained and detached. */
int orchfs_async_runtime_start(void);
void *orchfs_async_runtime_handle(void);
size_t orchfs_async_runtime_worker_count(void);
size_t orchfs_async_current_worker(void);
int orchfs_async_runtime_stop(void);
/* Read cache capacity actually reserved, which can be below the configured
 * budget. Zero when no cache is configured. */
size_t orchfs_async_read_cache_bytes(void);
/* Register the read cache arena with the device for DMA. The Runtime and its
 * filesystem exist before the device seam opens, so the KFS must call this
 * once device_init() has completed. Reports 0 when no cache is configured and
 * ENOTSUP when the arena or the build exposes no usable registration seam, in
 * which case fills stage through the device's bounce buffers. */
int orchfs_async_read_cache_attach_device(void);
/* Drop the DMA registration. The KFS must call this before device_close(),
 * because the registration outlives the filesystem object otherwise. */
int orchfs_async_read_cache_detach_device(void);
int orchfs_async_server_start(void);
void orchfs_async_server_request_stop(void);
int orchfs_async_server_stop(void);
int orchfs_async_server_is_running(void);
int orchfs_async_migration_start(void);
void orchfs_async_schedule_migration(void);
void orchfs_async_migration_stop(void);

/* Lock-free MPSC candidate queue used only by the in-process coroutine core.
 * Legacy LibFS builds retain their original LRU implementation. */
int orchfs_async_migration_enqueue_candidate(
    int64_t inode, int64_t block_offset, const int64_t *nvm_page_addresses,
    size_t page_count);
int orchfs_async_migration_take_candidate(
    int64_t *inode, int64_t *block_offset, int64_t *nvm_page_addresses,
    size_t page_count);
int orchfs_async_migration_candidates_pending(void);

#ifdef __cplusplus
}
#endif

#endif /* ORCHFS_KERNELFS_ASYNC_SERVER_BRIDGE_H */
