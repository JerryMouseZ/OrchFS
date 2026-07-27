#pragma once

#include "orchfs/async/filesystem.hpp"
#include "orchfs/async/result.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

namespace orchfs::async {

class Runtime;

enum class DurabilityMode : std::uint8_t {
  posix,
  strict,
};

// Parse an explicit ORCHFS_KFS_DURABILITY value. The environment-variable
// default is applied by the caller; empty and otherwise unknown values are
// rejected instead of silently selecting a mode.
[[nodiscard]] Result<DurabilityMode> parse_durability_mode(
    std::string_view value) noexcept;

// Production AsyncFilesystem adapter for the on-media OrchFS layout.  The
// module converts logical file operations into explicit asynchronous device
// phases; no blocking fd or device wrapper is part of its interface.
class KfsCoroutineCore final : public AsyncFilesystem {
 public:
  // read_cache_bytes is the total DRAM budget for device-backed blocks, split
  // evenly between inode-owner workers. Zero keeps the read and write paths
  // free of any cache lookup, which is the configured default. A non-zero
  // budget the machine cannot back is reported as an invalid argument rather
  // than started without the cache it asked for.
  [[nodiscard]] static Result<std::shared_ptr<KfsCoroutineCore>> create(
      Runtime& runtime, DurabilityMode durability = DurabilityMode::posix,
      std::size_t read_cache_bytes = 0);

  ~KfsCoroutineCore() override;

  KfsCoroutineCore(const KfsCoroutineCore&) = delete;
  KfsCoroutineCore& operator=(const KfsCoroutineCore&) = delete;

  [[nodiscard]] Task<Result<OpenedNode>> open(
      std::string path, int flags, std::uint32_t mode) override;
  [[nodiscard]] Task<Result<OpenedNode>> open_at(
      InodeNumber directory, std::string path, int flags,
      std::uint32_t mode) override;
  [[nodiscard]] Task<Result<void>> close(OpenedNode node) override;

  [[nodiscard]] Task<Result<std::size_t>> read(
      InodeNumber inode, std::uint64_t offset,
      std::span<std::byte> destination) override;
  [[nodiscard]] Task<Result<WriteResult>> write(
      InodeNumber inode, std::uint64_t offset,
      std::span<const std::byte> source, bool append) override;
  [[nodiscard]] bool write_is_durable_on_completion() const noexcept override;

  // Register the read cache arena with the device for DMA. The device seam
  // opens after the core is constructed, so the constructor's own attempt only
  // succeeds when a device is already present. Reports success when no cache
  // is configured and is a no-op once the arena is registered. Reports ENOTSUP
  // when the arena is not on hugetlb pages, because the device only accepts
  // pinned huge pages; fills then stage through its bounce buffers.
  [[nodiscard]] Result<void> attach_device_memory() noexcept;

  // Drop the DMA registration. Must run before the device seam closes, so the
  // caller cannot leave it to destruction. Reports success when nothing is
  // registered.
  [[nodiscard]] Result<void> detach_device_memory() noexcept;

  // Read cache capacity actually reserved, which the power-of-two set count
  // can round below the requested budget.
  [[nodiscard]] std::size_t read_cache_bytes() const noexcept;

  [[nodiscard]] Task<Result<FileStat>> stat(std::string path) override;
  [[nodiscard]] Task<Result<FileStat>> stat(InodeNumber inode) override;
  [[nodiscard]] Task<Result<FileSystemStat>> statfs(
      InodeNumber inode) override;
  [[nodiscard]] Task<Result<std::uint64_t>> seek(
      InodeNumber inode, std::uint64_t current_offset,
      std::int64_t offset, int whence) override;
  [[nodiscard]] Task<Result<void>> truncate(
      std::string path, std::uint64_t size) override;
  [[nodiscard]] Task<Result<void>> truncate(
      InodeNumber inode, std::uint64_t size) override;
  [[nodiscard]] Task<Result<void>> sync(InodeNumber inode) override;

  [[nodiscard]] Task<Result<void>> make_directory(
      std::string path, std::uint32_t mode) override;
  [[nodiscard]] Task<Result<void>> remove_directory(
      std::string path) override;
  [[nodiscard]] Task<Result<void>> unlink(std::string path) override;
  [[nodiscard]] Task<Result<void>> rename(
      std::string old_path, std::string new_path) override;

  [[nodiscard]] Task<Result<OpenedNode>> open_directory(
      std::string path) override;
  [[nodiscard]] Task<Result<OpenedNode>> open_directory(
      InodeNumber inode) override;
  [[nodiscard]] Task<Result<std::optional<DirectoryReadResult>>>
  try_read_directory_cached(InodeNumber inode, std::uint64_t cursor,
                            std::span<DirectoryRecord> entries) override;
  [[nodiscard]] Task<Result<DirectoryReadResult>> read_directory(
      InodeNumber inode, std::uint64_t cursor,
      std::span<DirectoryRecord> entries) override;
  [[nodiscard]] Task<Result<void>> close_directory(
      OpenedNode node) override;

  // Drain up to max_operations from the Runtime-owned migration inbox using
  // the same namespace gate, inode range map, allocator, and device phases as
  // foreground I/O. The bool result reports whether more candidates remain.
  [[nodiscard]] Task<Result<bool>> migrate(std::size_t max_operations);

  // Complete the configured device and PMEM durability fence before KFS tears
  // down its metadata cache or backing device.
  [[nodiscard]] Task<Result<void>> shutdown();

 private:
  class Impl;

  explicit KfsCoroutineCore(std::unique_ptr<Impl> impl) noexcept;
  std::unique_ptr<Impl> impl_;
};

}  // namespace orchfs::async
