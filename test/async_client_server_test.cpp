#include "orchfs/async/client.hpp"
#include "orchfs/async/filesystem.hpp"
#include "orchfs/async/ipc_transport.hpp"
#include "orchfs/async/repro_trace.hpp"
#include "orchfs/async/rpc_protocol.hpp"
#include "orchfs/async/runtime.hpp"
#include "orchfs/async/server.hpp"

extern "C" {
#include "../KernelFS/async_device.h"
}

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdarg>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <dlfcn.h>
#include <filesystem>
#include <fcntl.h>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/vfs.h>
#include <sys/wait.h>
#include <unistd.h>
#include <poll.h>

extern "C" {
int orchfs_open(const char* pathname, int flags, ...);
int orchfs_openat(int dirfd, const char* pathname, int flags, ...);
int orchfs_close(int fd);
std::int64_t orchfs_pwrite(int fd, const void* buffer, std::int64_t length,
                           std::int64_t offset);
std::int64_t orchfs_pread(int fd, void* buffer, std::int64_t length,
                          std::int64_t offset);
int orchfs_mkdir(const char* pathname, std::uint16_t mode);
int orchfs_rmdir(const char* pathname);
int orchfs_unlink(const char* pathname);
int orchfs_fstatfs(int fd, struct statfs* value);
int orchfs_stat(const char* pathname, struct stat* value);
int orchfs_fstat(int fd, struct stat* value);
int orchfs_truncate(const char* pathname, std::size_t length);
int orchfs_ftruncate(int fd, std::size_t length);
int orchfs_fsync(int fd);
int orchfs_rename(const char* old_path, const char* new_path);
}

namespace {

std::string root_path;
std::atomic<std::size_t> legacy_call_count{0};
std::atomic<bool> legacy_called_on_runtime{false};
std::atomic<std::size_t> namespace_handle_call_count{0};
std::atomic<bool> namespace_handle_called_off_owner{false};
std::atomic<std::size_t> lifecycle_call_count{0};
std::atomic<bool> lifecycle_called_off_owner{false};
std::atomic<std::size_t> inode_owner_call_count{0};
std::atomic<bool> inode_called_off_owner{false};
std::atomic<std::size_t> synchronous_write_sync_count{0};
std::atomic<std::size_t> data_synchronous_write_sync_count{0};
std::atomic<std::size_t> adapter_fsync_sync_count{0};
std::atomic<std::size_t> durable_adapter_fsync_sync_count{0};
std::atomic<bool> host_writes_durable{false};
enum class DirectoryCacheBehavior : int {
  miss,
  hit,
  pause_first_then_hit,
  pause_then_miss,
};
std::atomic<DirectoryCacheBehavior> directory_cache_behavior{
    DirectoryCacheBehavior::miss};
std::atomic<std::size_t> cached_directory_call_count{0};
std::array<std::atomic<std::size_t>, 8> cached_directory_workers{};
std::array<std::atomic<std::uint64_t>, 8> cached_directory_cursors{};
std::atomic<bool> cached_directory_pause_entered{false};
std::atomic<bool> cached_directory_pause_release{false};
std::atomic<std::size_t> cold_directory_call_count{0};
std::atomic<std::uint64_t> cold_directory_cursor{
    std::numeric_limits<std::uint64_t>::max()};
std::atomic<std::size_t> cold_directory_worker{
    std::numeric_limits<std::size_t>::max()};
std::mutex file_handle_mutex;
std::unordered_map<int, std::string> file_handle_paths;
std::unordered_set<int> close_failed_once;
std::atomic<std::size_t> active_legacy_handles{0};
std::atomic<bool> delayed_adapter_concurrency_once{false};
std::atomic<bool> delayed_adapter_directory_shutdown_once{false};
std::atomic<bool> delayed_direct_async_multiplex_once{false};
std::atomic<bool> delayed_preferred_lane_direct_once{false};

// Opt-in integration benchmark. It measures the coroutine Runtime, shared-memory
// RPC, server dispatch, and blocking-adapter path against /tmp; it is not an
// SPDK media benchmark and is intentionally excluded from ordinary CTest runs.
constexpr std::size_t benchmark_default_block_size = 64U * 1024U;
constexpr std::size_t benchmark_min_block_size = 4U * 1024U;
constexpr std::size_t benchmark_max_block_size = 1024U * 1024U;
constexpr std::size_t benchmark_stream_count = 4;
constexpr std::size_t benchmark_warmup_operations = 64;
constexpr std::size_t benchmark_default_timed_operations = 4096;

std::size_t session_churn_count() {
  constexpr std::size_t default_count = 64;
  const char* value = std::getenv("ORCHFS_SESSION_CHURN_COUNT");
  if (value == nullptr || *value == '\0') {
    return default_count;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(value, &end, 10);
  if (errno != 0 || end == value || *end != '\0' || parsed == 0 ||
      parsed > 10000) {
    throw std::runtime_error("invalid ORCHFS_SESSION_CHURN_COUNT");
  }
  return static_cast<std::size_t>(parsed);
}

bool ipc_hugepages_requested() noexcept {
  const char* value = std::getenv("ORCHFS_IPC_HUGEPAGES");
  return value != nullptr &&
         (std::strcmp(value, "1") == 0 || std::strcmp(value, "true") == 0);
}

void record_legacy_call() {
  legacy_call_count.fetch_add(1, std::memory_order_relaxed);
}

void record_host_io_call() {
  record_legacy_call();
  if (orchfs::async::Runtime::current() != nullptr) {
    legacy_called_on_runtime.store(true, std::memory_order_relaxed);
  }
}

void record_namespace_handle_call() {
  namespace_handle_call_count.fetch_add(1, std::memory_order_relaxed);
  if (orchfs::async::Runtime::current_worker() != 0) {
    namespace_handle_called_off_owner.store(true, std::memory_order_relaxed);
  }
}

void record_lifecycle_call() {
  lifecycle_call_count.fetch_add(1, std::memory_order_relaxed);
  if (orchfs::async::Runtime::current_worker() != 0) {
    lifecycle_called_off_owner.store(true, std::memory_order_relaxed);
  }
}

void record_inode_owner_call(orchfs::async::InodeNumber inode) {
  inode_owner_call_count.fetch_add(1, std::memory_order_relaxed);
  auto* runtime = orchfs::async::Runtime::current();
  if (runtime == nullptr || orchfs::async::Runtime::current_worker() !=
                                runtime->owner_for(
                                    static_cast<std::uint64_t>(inode))) {
    inode_called_off_owner.store(true, std::memory_order_relaxed);
  }
}

void reset_directory_cache_observation(DirectoryCacheBehavior behavior) {
  directory_cache_behavior.store(behavior, std::memory_order_release);
  cached_directory_call_count.store(0, std::memory_order_release);
  for (auto& worker : cached_directory_workers) {
    worker.store(std::numeric_limits<std::size_t>::max(),
                 std::memory_order_release);
  }
  for (auto& cursor : cached_directory_cursors) {
    cursor.store(std::numeric_limits<std::uint64_t>::max(),
                 std::memory_order_release);
  }
  cached_directory_pause_entered.store(false, std::memory_order_release);
  cached_directory_pause_release.store(false, std::memory_order_release);
  cold_directory_call_count.store(0, std::memory_order_release);
  cold_directory_cursor.store(std::numeric_limits<std::uint64_t>::max(),
                              std::memory_order_release);
  cold_directory_worker.store(std::numeric_limits<std::size_t>::max(),
                              std::memory_order_release);
}

struct DirectoryCachePauseRelease final {
  ~DirectoryCachePauseRelease() {
    cached_directory_pause_release.store(true, std::memory_order_release);
  }
};

std::string host_path(const char* path) {
  std::string_view view(path == nullptr ? "" : path);
  while (!view.empty() && view.front() == '/') {
    view.remove_prefix(1);
  }
  return root_path + "/" + std::string(view);
}

void remember_file_handle(int fd, std::string path) {
  if (fd < 0) {
    return;
  }
  {
    std::lock_guard lock(file_handle_mutex);
    file_handle_paths.insert_or_assign(fd, std::move(path));
  }
  active_legacy_handles.fetch_add(1, std::memory_order_relaxed);
}

bool file_path_is(int fd, std::string_view expected) {
  std::lock_guard lock(file_handle_mutex);
  const auto found = file_handle_paths.find(fd);
  return found != file_handle_paths.end() && found->second == expected;
}

bool file_path_starts_with(int fd, std::string_view prefix) {
  std::lock_guard lock(file_handle_mutex);
  const auto found = file_handle_paths.find(fd);
  return found != file_handle_paths.end() &&
         found->second.starts_with(prefix);
}

void delay_adapter_lifecycle_race(int fd) {
  if (file_path_starts_with(fd, "/adapter-concurrency-") &&
      !delayed_adapter_concurrency_once.exchange(true,
                                                 std::memory_order_acq_rel)) {
    // Keep one server operation resident long enough for all 64 application
    // threads to enter the adapter. This makes the concurrency assertion
    // deterministic even on the in-memory host test double.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    return;
  }
  if (file_path_starts_with(fd, "/preferred-lane-direct-") &&
      !delayed_preferred_lane_direct_once.exchange(
          true, std::memory_order_acq_rel)) {
    const std::string marker_path =
        root_path + "/.preferred-lane-direct-active";
    const int marker = ::open(marker_path.c_str(),
                              O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
    if (marker >= 0) {
      (void)::close(marker);
    }
    const std::string release_path =
        root_path + "/.preferred-lane-direct-release";
    for (int retry = 0;
         retry < 5000 && ::access(release_path.c_str(), F_OK) != 0; ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return;
  }
  const char* marker_name = nullptr;
  if (file_path_is(fd, "/adapter-close-race")) {
    marker_name = ".adapter-close-race-active";
  } else if (file_path_is(fd, "/adapter-shutdown-race")) {
    marker_name = ".adapter-shutdown-race-active";
  }
  if (marker_name == nullptr) {
    return;
  }

  const std::string marker_path = root_path + "/" + marker_name;
  const int marker = ::open(marker_path.c_str(),
                            O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
  if (marker >= 0) {
    (void)::close(marker);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
}

void delay_adapter_directory_shutdown_race(std::string_view path) {
  const char* marker_name = nullptr;
  std::atomic<bool>* delayed_once = nullptr;
  if (path == "/adapter-directory-shutdown-race") {
    marker_name = ".adapter-directory-shutdown-race-active";
    delayed_once = &delayed_adapter_directory_shutdown_once;
  } else if (path == "/client-direct-async-multiplex") {
    marker_name = ".client-direct-async-multiplex-active";
    delayed_once = &delayed_direct_async_multiplex_once;
  }
  if (delayed_once == nullptr ||
      delayed_once->exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  const std::string marker_path = root_path + "/" + marker_name;
  const int marker = ::open(marker_path.c_str(),
                            O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
  if (marker >= 0) {
    (void)::close(marker);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
}

bool fail_this_close_once(int fd) {
  std::lock_guard lock(file_handle_mutex);
  const auto found = file_handle_paths.find(fd);
  return found != file_handle_paths.end() && found->second == "/close-retry" &&
         close_failed_once.insert(fd).second;
}

int legacy_open_flags(int flags) noexcept {
  int ignored = O_TRUNC | O_APPEND;
#ifdef O_DIRECTORY
  // The production legacy core ignores O_DIRECTORY. Keep the test double from
  // hiding the server-side fd type validation behind host open(2) behavior.
  ignored |= O_DIRECTORY;
#endif
  return flags & ~ignored;
}

void forget_file_handle(int fd) {
  bool erased = false;
  {
    std::lock_guard lock(file_handle_mutex);
    erased = file_handle_paths.erase(fd) != 0;
    close_failed_once.erase(fd);
  }
  if (erased) {
    active_legacy_handles.fetch_sub(1, std::memory_order_relaxed);
  }
}

template <typename T>
T run(orchfs::async::Runtime& runtime,
      orchfs::async::Task<orchfs::async::Result<T>> task) {
  auto submitted = runtime.submit(std::move(task));
  if (!submitted) {
    throw std::system_error(submitted.error());
  }
  auto handle = std::move(submitted).value();
  auto joined = std::move(handle).join();
  if (!joined) {
    throw std::system_error(joined.error());
  }
  auto result = std::move(joined).value();
  if (!result) {
    throw std::system_error(result.error());
  }
  return std::move(result).value();
}

void run(orchfs::async::Runtime& runtime,
         orchfs::async::Task<orchfs::async::Result<void>> task) {
  auto submitted = runtime.submit(std::move(task));
  if (!submitted) {
    throw std::system_error(submitted.error());
  }
  auto handle = std::move(submitted).value();
  auto joined = std::move(handle).join();
  if (!joined) {
    throw std::system_error(joined.error());
  }
  auto result = std::move(joined).value();
  if (!result) {
    throw std::system_error(result.error());
  }
}

template <typename T>
std::error_code run_error(
    orchfs::async::Runtime& runtime,
    orchfs::async::Task<orchfs::async::Result<T>> task) {
  auto submitted = runtime.submit(std::move(task));
  if (!submitted) {
    return submitted.error();
  }
  auto joined = std::move(submitted).value().join();
  if (!joined) {
    return joined.error();
  }
  auto result = std::move(joined).value();
  return result ? std::error_code{} : result.error();
}

void require(bool condition, std::string_view message) {
  if (!condition) {
    throw std::runtime_error(std::string(message));
  }
}

class HostAsyncFilesystem final : public orchfs::async::AsyncFilesystem {
 public:
  [[nodiscard]] bool write_is_durable_on_completion() const noexcept override {
    return host_writes_durable.load(std::memory_order_acquire);
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::OpenedNode>> open(
      std::string path, int flags, std::uint32_t mode) override {
    co_return open_impl(-1, std::move(path), flags, mode);
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::OpenedNode>> open_at(
      orchfs::async::InodeNumber directory, std::string path, int flags,
      std::uint32_t mode) override {
    record_namespace_handle_call();
    co_return open_impl(directory, std::move(path), flags, mode);
  }

  orchfs::async::Task<orchfs::async::Result<void>> close(
      orchfs::async::OpenedNode node) override {
    record_lifecycle_call();
    co_return close_impl(node.inode);
  }

  orchfs::async::Task<orchfs::async::Result<std::size_t>> read(
      orchfs::async::InodeNumber inode, std::uint64_t offset,
      std::span<std::byte> destination) override {
    record_inode_owner_call(inode);
    std::lock_guard lock(mutex_);
    const int fd = find_fd_locked(inode);
    if (fd < 0) {
      co_return failure<std::size_t>(EBADF);
    }
    const auto result = orchfs_pread(
        fd, destination.data(), static_cast<std::int64_t>(destination.size()),
        static_cast<std::int64_t>(offset));
    if (result < 0) {
      co_return failure<std::size_t>(current_error(EIO));
    }
    co_return orchfs::async::Result<std::size_t>::success(
        static_cast<std::size_t>(result));
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::WriteResult>> write(
      orchfs::async::InodeNumber inode, std::uint64_t offset,
      std::span<const std::byte> source, bool append) override {
    record_inode_owner_call(inode);
    std::lock_guard lock(mutex_);
    const int fd = find_fd_locked(inode);
    if (fd < 0) {
      co_return failure<orchfs::async::WriteResult>(EBADF);
    }
    delay_adapter_lifecycle_race(fd);
    struct stat value {};
    if (orchfs_fstat(fd, &value) != 0) {
      co_return failure<orchfs::async::WriteResult>(current_error(EIO));
    }
    const auto actual = append ? static_cast<std::uint64_t>(value.st_size)
                               : offset;
    if (actual > static_cast<std::uint64_t>(value.st_size)) {
      co_return orchfs::async::Result<orchfs::async::WriteResult>::success(
          {.bytes = 0, .offset = actual});
    }
    const auto result = orchfs_pwrite(
        fd, source.data(), static_cast<std::int64_t>(source.size()),
        static_cast<std::int64_t>(actual));
    if (result < 0) {
      co_return failure<orchfs::async::WriteResult>(current_error(EIO));
    }
    co_return orchfs::async::Result<orchfs::async::WriteResult>::success({
        .bytes = static_cast<std::size_t>(result),
        .offset = actual,
    });
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::FileStat>> stat(
      std::string path) override {
    struct stat value {};
    if (orchfs_stat(path.c_str(), &value) != 0) {
      co_return failure<orchfs::async::FileStat>(current_error(ENOENT));
    }
    co_return orchfs::async::Result<orchfs::async::FileStat>::success(
        to_stat(value));
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::FileStat>> stat(
      orchfs::async::InodeNumber inode) override {
    record_inode_owner_call(inode);
    std::lock_guard lock(mutex_);
    const int fd = find_fd_locked(inode);
    struct stat value {};
    if (fd < 0) {
      co_return failure<orchfs::async::FileStat>(EBADF);
    }
    if (orchfs_fstat(fd, &value) != 0) {
      co_return failure<orchfs::async::FileStat>(current_error(EIO));
    }
    co_return orchfs::async::Result<orchfs::async::FileStat>::success(
        to_stat(value));
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::FileSystemStat>>
  statfs(orchfs::async::InodeNumber inode) override {
    record_inode_owner_call(inode);
    std::lock_guard lock(mutex_);
    const int fd = find_fd_locked(inode);
    struct statfs value {};
    if (fd < 0) {
      co_return failure<orchfs::async::FileSystemStat>(EBADF);
    }
    if (orchfs_fstatfs(fd, &value) != 0) {
      co_return failure<orchfs::async::FileSystemStat>(current_error(EIO));
    }
    co_return orchfs::async::Result<orchfs::async::FileSystemStat>::success({
        .type = static_cast<std::uint64_t>(value.f_type),
        .block_size = static_cast<std::uint64_t>(value.f_bsize),
        .blocks = static_cast<std::uint64_t>(value.f_blocks),
        .blocks_free = static_cast<std::uint64_t>(value.f_bfree),
        .blocks_available = static_cast<std::uint64_t>(value.f_bavail),
        .files = static_cast<std::uint64_t>(value.f_files),
        .files_free = static_cast<std::uint64_t>(value.f_ffree),
        .name_length = static_cast<std::uint64_t>(value.f_namelen),
        .fragment_size = static_cast<std::uint64_t>(value.f_frsize),
        .flags = static_cast<std::uint64_t>(value.f_flags),
    });
  }

  orchfs::async::Task<orchfs::async::Result<std::uint64_t>> seek(
      orchfs::async::InodeNumber inode, std::uint64_t current_offset,
      std::int64_t offset, int whence) override {
    record_inode_owner_call(inode);
    std::uint64_t base = 0;
    if (whence == SEEK_CUR) {
      base = current_offset;
    } else if (whence == SEEK_END) {
      std::lock_guard lock(mutex_);
      const int fd = find_fd_locked(inode);
      struct stat value {};
      if (fd < 0) {
        co_return failure<std::uint64_t>(EBADF);
      }
      if (orchfs_fstat(fd, &value) != 0) {
        co_return failure<std::uint64_t>(current_error(EIO));
      }
      base = static_cast<std::uint64_t>(value.st_size);
    } else if (whence != SEEK_SET) {
      co_return failure<std::uint64_t>(EINVAL);
    }
    if (offset < 0) {
      const auto amount = static_cast<std::uint64_t>(-(offset + 1)) + 1;
      if (amount > base) {
        co_return failure<std::uint64_t>(EINVAL);
      }
      co_return orchfs::async::Result<std::uint64_t>::success(base - amount);
    }
    if (static_cast<std::uint64_t>(offset) >
        std::numeric_limits<std::uint64_t>::max() - base) {
      co_return failure<std::uint64_t>(EOVERFLOW);
    }
    co_return orchfs::async::Result<std::uint64_t>::success(
        base + static_cast<std::uint64_t>(offset));
  }

  orchfs::async::Task<orchfs::async::Result<void>> truncate(
      std::string path, std::uint64_t size) override {
    if (orchfs_truncate(path.c_str(), static_cast<std::size_t>(size)) != 0) {
      co_return failure_void(current_error(EIO));
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<void>> truncate(
      orchfs::async::InodeNumber inode, std::uint64_t size) override {
    record_inode_owner_call(inode);
    std::lock_guard lock(mutex_);
    const int fd = find_fd_locked(inode);
    if (fd < 0) {
      co_return failure_void(EBADF);
    }
    if (orchfs_ftruncate(fd, static_cast<std::size_t>(size)) != 0) {
      co_return failure_void(current_error(EIO));
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<void>> sync(
      orchfs::async::InodeNumber inode) override {
    record_inode_owner_call(inode);
    std::lock_guard lock(mutex_);
    const int fd = find_fd_locked(inode);
    if (fd < 0) {
      co_return failure_void(EBADF);
    }
    if (file_path_is(fd, "/synchronous-write-failure")) {
      co_return failure_void(EIO);
    }
    if (file_path_is(fd, "/synchronous-write")) {
      synchronous_write_sync_count.fetch_add(1, std::memory_order_relaxed);
    } else if (file_path_is(fd, "/data-synchronous-write")) {
      data_synchronous_write_sync_count.fetch_add(1,
                                                   std::memory_order_relaxed);
    } else if (file_path_is(fd, "/adapter-fsync")) {
      adapter_fsync_sync_count.fetch_add(1, std::memory_order_relaxed);
    } else if (file_path_is(fd, "/adapter-durable-fsync")) {
      durable_adapter_fsync_sync_count.fetch_add(1,
                                                  std::memory_order_relaxed);
    }
    if (orchfs_fsync(fd) != 0) {
      co_return failure_void(current_error(EIO));
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<void>> make_directory(
      std::string path, std::uint32_t mode) override {
    if (orchfs_mkdir(path.c_str(), static_cast<std::uint16_t>(mode)) != 0) {
      co_return failure_void(current_error(EIO));
    }
    if (path == "/adapter-enable-durable") {
      host_writes_durable.store(true, std::memory_order_release);
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<void>> remove_directory(
      std::string path) override {
    if (orchfs_rmdir(path.c_str()) != 0) {
      co_return failure_void(current_error(EIO));
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<void>> unlink(
      std::string path) override {
    if (orchfs_unlink(path.c_str()) != 0) {
      co_return failure_void(current_error(EIO));
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<void>> rename(
      std::string old_path, std::string new_path) override {
    if (orchfs_rename(old_path.c_str(), new_path.c_str()) != 0) {
      co_return failure_void(current_error(EIO));
    }
    std::lock_guard lock(mutex_);
    for (auto& [inode, path] : paths_) {
      if (path == old_path) {
        path = new_path;
      }
    }
    co_return orchfs::async::Result<void>::success();
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::OpenedNode>>
  open_directory(std::string path) override {
    auto result = open_impl(-1, std::move(path), O_RDONLY, 0);
    if (!result) {
      co_return result;
    }
    if (result.value().type != orchfs::async::NodeType::directory) {
      co_return failure<orchfs::async::OpenedNode>(ENOTDIR);
    }
    co_return result;
  }

  orchfs::async::Task<orchfs::async::Result<orchfs::async::OpenedNode>>
  open_directory(orchfs::async::InodeNumber inode) override {
    record_namespace_handle_call();
    std::lock_guard lock(mutex_);
    const int source = find_fd_locked(inode);
    if (source < 0) {
      co_return failure<orchfs::async::OpenedNode>(EBADF);
    }
    struct stat value {};
    if (orchfs_fstat(source, &value) != 0 || !S_ISDIR(value.st_mode)) {
      co_return failure<orchfs::async::OpenedNode>(ENOTDIR);
    }
    const int duplicate = ::dup(source);
    if (duplicate < 0) {
      co_return failure<orchfs::async::OpenedNode>(current_error(EIO));
    }
    remember_file_handle(duplicate, paths_[inode]);
    descriptors_[inode].push_back(duplicate);
    co_return orchfs::async::Result<orchfs::async::OpenedNode>::success({
        .inode = inode,
        .type = orchfs::async::NodeType::directory,
    });
  }

  orchfs::async::Task<orchfs::async::Result<std::optional<
      orchfs::async::DirectoryReadResult>>>
  try_read_directory_cached(
      orchfs::async::InodeNumber inode, std::uint64_t cursor,
      std::span<orchfs::async::DirectoryRecord> entries) override {
    const std::size_t call =
        cached_directory_call_count.fetch_add(1, std::memory_order_acq_rel);
    if (call < cached_directory_workers.size()) {
      cached_directory_workers[call].store(
          orchfs::async::Runtime::current_worker(), std::memory_order_release);
      cached_directory_cursors[call].store(cursor, std::memory_order_release);
    }
    const auto behavior =
        directory_cache_behavior.load(std::memory_order_acquire);
    if (behavior == DirectoryCacheBehavior::pause_then_miss ||
        (behavior == DirectoryCacheBehavior::pause_first_then_hit &&
         call == 0)) {
      cached_directory_pause_entered.store(true, std::memory_order_release);
      while (!cached_directory_pause_release.load(std::memory_order_acquire)) {
        auto yielded = co_await orchfs::async::Runtime::yield();
        if (!yielded) {
          co_return orchfs::async::Result<std::optional<
              orchfs::async::DirectoryReadResult>>::failure(yielded.error());
        }
      }
    }
    if (behavior != DirectoryCacheBehavior::hit &&
        behavior != DirectoryCacheBehavior::pause_first_then_hit) {
      co_return orchfs::async::Result<std::optional<
          orchfs::async::DirectoryReadResult>>::success(std::nullopt);
    }
    auto read = read_directory_impl(inode, cursor, entries);
    if (!read) {
      co_return orchfs::async::Result<std::optional<
          orchfs::async::DirectoryReadResult>>::failure(read.error());
    }
    co_return orchfs::async::Result<std::optional<
        orchfs::async::DirectoryReadResult>>::success(read.value());
  }

  orchfs::async::Task<
      orchfs::async::Result<orchfs::async::DirectoryReadResult>>
  read_directory(orchfs::async::InodeNumber inode, std::uint64_t cursor,
                 std::span<orchfs::async::DirectoryRecord> entries) override {
    record_inode_owner_call(inode);
    cold_directory_call_count.fetch_add(1, std::memory_order_acq_rel);
    cold_directory_cursor.store(cursor, std::memory_order_release);
    cold_directory_worker.store(orchfs::async::Runtime::current_worker(),
                                std::memory_order_release);
    co_return read_directory_impl(inode, cursor, entries);
  }

  orchfs::async::Task<orchfs::async::Result<void>> close_directory(
      orchfs::async::OpenedNode node) override {
    record_lifecycle_call();
    co_return close_impl(node.inode);
  }

 private:
  orchfs::async::Result<orchfs::async::DirectoryReadResult>
  read_directory_impl(
      orchfs::async::InodeNumber inode, std::uint64_t cursor,
      std::span<orchfs::async::DirectoryRecord> entries) {
    if (cursor < 512 || cursor % 256 != 0) {
      return failure<orchfs::async::DirectoryReadResult>(EINVAL);
    }
    std::string path;
    {
      std::lock_guard lock(mutex_);
      const auto found = paths_.find(inode);
      if (found == paths_.end()) {
        return failure<orchfs::async::DirectoryReadResult>(EBADF);
      }
      path = found->second;
    }
    delay_adapter_directory_shutdown_race(path);
    DIR* directory = ::opendir(host_path(path.c_str()).c_str());
    if (directory == nullptr) {
      return failure<orchfs::async::DirectoryReadResult>(current_error(EIO));
    }
    const std::uint64_t skip = cursor / 256 - 2;
    std::uint64_t logical = 0;
    std::size_t count = 0;
    while (dirent* entry = ::readdir(directory)) {
      if (std::strcmp(entry->d_name, ".") == 0 ||
          std::strcmp(entry->d_name, "..") == 0) {
        continue;
      }
      if (logical < skip) {
        ++logical;
        continue;
      }
      if (count == entries.size()) {
        break;
      }
      ++logical;
      orchfs::async::DirectoryRecord record{
          .inode = static_cast<std::uint64_t>(entry->d_ino),
          .offset = static_cast<std::int64_t>(512 + logical * 256),
          .name_length = static_cast<std::uint16_t>(
              std::strlen(entry->d_name)),
          .type = entry->d_type,
      };
      if (record.name_length > record.name.size()) {
        (void)::closedir(directory);
        return failure<orchfs::async::DirectoryReadResult>(ENAMETOOLONG);
      }
      std::memcpy(record.name.data(), entry->d_name, record.name_length);
      entries[count++] = record;
    }
    (void)::closedir(directory);
    return orchfs::async::Result<
        orchfs::async::DirectoryReadResult>::success({
        .count = count,
        .next_cursor = 512 + logical * 256,
    });
  }
  template <typename T>
  static orchfs::async::Result<T> failure(int error) {
    return orchfs::async::Result<T>::failure(
        std::error_code(error, std::generic_category()));
  }

  static orchfs::async::Result<void> failure_void(int error) {
    return orchfs::async::Result<void>::failure(
        std::error_code(error, std::generic_category()));
  }

  static int current_error(int fallback) noexcept {
    return errno != 0 ? errno : fallback;
  }

  static orchfs::async::NodeType type_for(mode_t mode) noexcept {
    if (S_ISDIR(mode)) {
      return orchfs::async::NodeType::directory;
    }
    if (S_ISREG(mode)) {
      return orchfs::async::NodeType::regular;
    }
    return orchfs::async::NodeType::unknown;
  }

  static orchfs::async::FileStat to_stat(const struct stat& value) noexcept {
    return {
        .device = value.st_dev,
        .inode = value.st_ino,
        .mode = value.st_mode,
        .link_count = value.st_nlink,
        .uid = value.st_uid,
        .gid = value.st_gid,
        .rdev = value.st_rdev,
        .size = value.st_size,
        .block_size = value.st_blksize,
        .blocks = value.st_blocks,
        .atime_seconds = value.st_atim.tv_sec,
        .atime_nanoseconds = value.st_atim.tv_nsec,
        .mtime_seconds = value.st_mtim.tv_sec,
        .mtime_nanoseconds = value.st_mtim.tv_nsec,
        .ctime_seconds = value.st_ctim.tv_sec,
        .ctime_nanoseconds = value.st_ctim.tv_nsec,
    };
  }

  orchfs::async::Result<orchfs::async::OpenedNode> open_impl(
      orchfs::async::InodeNumber directory, std::string path, int flags,
      std::uint32_t mode) {
    std::lock_guard lock(mutex_);
    int fd = -1;
    std::string full_path = path;
    if (directory >= 0 && !path.empty() && path.front() != '/') {
      const int directory_fd = find_fd_locked(directory);
      if (directory_fd < 0) {
        return failure<orchfs::async::OpenedNode>(EBADF);
      }
      fd = orchfs_openat(directory_fd, path.c_str(), flags, mode);
      const auto parent = paths_.find(directory);
      if (parent != paths_.end()) {
        full_path = parent->second;
        if (!full_path.empty() && full_path.back() != '/') {
          full_path.push_back('/');
        }
        full_path += path;
      }
    } else {
      fd = orchfs_open(path.c_str(), flags, mode);
    }
    if (fd < 0) {
      return failure<orchfs::async::OpenedNode>(current_error(ENOENT));
    }
    struct stat value {};
    if (orchfs_fstat(fd, &value) != 0) {
      const int error = current_error(EIO);
      (void)orchfs_close(fd);
      return failure<orchfs::async::OpenedNode>(error);
    }
    if ((flags & O_TRUNC) != 0 && S_ISREG(value.st_mode) &&
        orchfs_ftruncate(fd, 0) != 0) {
      const int error = current_error(EIO);
      (void)orchfs_close(fd);
      return failure<orchfs::async::OpenedNode>(error);
    }
    const auto type = type_for(value.st_mode);
    if (type == orchfs::async::NodeType::unknown) {
      (void)orchfs_close(fd);
      return failure<orchfs::async::OpenedNode>(ENOTSUP);
    }
    descriptors_[static_cast<std::int64_t>(value.st_ino)].push_back(fd);
    paths_.insert_or_assign(static_cast<std::int64_t>(value.st_ino),
                            std::move(full_path));
    return orchfs::async::Result<orchfs::async::OpenedNode>::success({
        .inode = static_cast<std::int64_t>(value.st_ino),
        .type = type,
    });
  }

  orchfs::async::Result<void> close_impl(
      orchfs::async::InodeNumber inode) {
    std::lock_guard lock(mutex_);
    const auto found = descriptors_.find(inode);
    if (found == descriptors_.end() || found->second.empty()) {
      return failure_void(EBADF);
    }
    const int fd = found->second.back();
    if (orchfs_close(fd) != 0) {
      return failure_void(current_error(EIO));
    }
    found->second.pop_back();
    if (found->second.empty()) {
      descriptors_.erase(found);
    }
    return orchfs::async::Result<void>::success();
  }

  int find_fd_locked(orchfs::async::InodeNumber inode) const noexcept {
    const auto found = descriptors_.find(inode);
    return found == descriptors_.end() || found->second.empty()
               ? -1
               : found->second.back();
  }

  std::mutex mutex_;
  std::unordered_map<orchfs::async::InodeNumber, std::vector<int>> descriptors_;
  std::unordered_map<orchfs::async::InodeNumber, std::string> paths_;
};

std::vector<unsigned> benchmark_cpu_set(const char* variable) {
  const char* value = std::getenv(variable);
  if (value == nullptr || *value == '\0') {
    return {};
  }

  std::vector<unsigned> cpus;
  const char* cursor = value;
  while (*cursor != '\0') {
    errno = 0;
    char* end = nullptr;
    const unsigned long cpu = std::strtoul(cursor, &end, 10);
    require(end != cursor && errno == 0 && cpu < CPU_SETSIZE,
            std::string("invalid CPU list in ") + variable);
    require(std::find(cpus.begin(), cpus.end(), static_cast<unsigned>(cpu)) ==
                cpus.end(),
            std::string("duplicate CPU in ") + variable);
    cpus.push_back(static_cast<unsigned>(cpu));
    if (*end == '\0') {
      break;
    }
    require(*end == ',' && end[1] != '\0',
            std::string("invalid CPU list in ") + variable);
    cursor = end + 1;
  }
  require(cpus.size() >= benchmark_stream_count,
          std::string("too few CPUs in ") + variable);
  return cpus;
}

std::size_t benchmark_spin_count() {
  const char* value = std::getenv("ORCHFS_ASYNC_BENCHMARK_SPIN");
  if (value == nullptr || *value == '\0') {
    return 256;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long count = std::strtoull(value, &end, 10);
  require(end != value && *end == '\0' && errno == 0 &&
              count <= std::numeric_limits<std::size_t>::max(),
          "invalid ORCHFS_ASYNC_BENCHMARK_SPIN");
  return static_cast<std::size_t>(count);
}

std::size_t benchmark_block_size() {
  const char* value = std::getenv("ORCHFS_LAYERED_BENCHMARK_BLOCK_SIZE");
  if (value == nullptr || *value == '\0') {
    return benchmark_default_block_size;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long size = std::strtoull(value, &end, 10);
  require(end != value && *end == '\0' && errno == 0 &&
              size >= benchmark_min_block_size &&
              size <= benchmark_max_block_size && (size & (size - 1)) == 0,
          "invalid ORCHFS_LAYERED_BENCHMARK_BLOCK_SIZE");
  return static_cast<std::size_t>(size);
}

std::size_t benchmark_timed_operations() {
  const char* value = std::getenv("ORCHFS_ASYNC_BENCHMARK_OPERATIONS");
  if (value == nullptr || *value == '\0') {
    return benchmark_default_timed_operations;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long count = std::strtoull(value, &end, 10);
  require(end != value && *end == '\0' && errno == 0 && count != 0 &&
              count <= 1'000'000,
          "invalid ORCHFS_ASYNC_BENCHMARK_OPERATIONS");
  return static_cast<std::size_t>(count);
}

std::size_t benchmark_repetitions() {
  const char* value = std::getenv("ORCHFS_ASYNC_BENCHMARK_REPETITIONS");
  if (value == nullptr || *value == '\0') {
    return 1;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long count = std::strtoull(value, &end, 10);
  require(end != value && *end == '\0' && errno == 0 && count != 0 &&
              count <= 1000,
          "invalid ORCHFS_ASYNC_BENCHMARK_REPETITIONS");
  return static_cast<std::size_t>(count);
}

std::size_t benchmark_coroutine_count(std::size_t timed_operations) {
  const char* value = std::getenv("ORCHFS_ASYNC_BENCHMARK_COROUTINES");
  if (value == nullptr || *value == '\0') {
    constexpr std::size_t default_count = 64;
    require(default_count <= benchmark_stream_count * timed_operations &&
                (benchmark_stream_count * timed_operations) % default_count ==
                    0,
            "benchmark operation count is incompatible with the default "
            "coroutine count");
    return default_count;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long count = std::strtoull(value, &end, 10);
  require(end != value && *end == '\0' && errno == 0 && count != 0 &&
              count <= benchmark_stream_count * timed_operations &&
              count % benchmark_stream_count == 0 &&
              (benchmark_stream_count * timed_operations) % count ==
                  0,
          "invalid ORCHFS_ASYNC_BENCHMARK_COROUTINES");
  return static_cast<std::size_t>(count);
}

orchfs::async::Task<orchfs::async::Result<std::uint64_t>>
benchmark_write_stream(orchfs::async::File& file,
                       std::span<const std::byte> buffer,
                       std::size_t operations, std::uint64_t first_offset,
                       std::uint64_t offset_stride = 0,
                       bool sync_after = true,
                       std::vector<std::chrono::nanoseconds>* latencies =
                           nullptr) {
  if (offset_stride == 0) {
    offset_stride = buffer.size();
  }
  std::uint64_t completed = 0;
  for (std::size_t operation = 0; operation < operations; ++operation) {
    const auto offset = first_offset + operation * offset_stride;
    const auto started = std::chrono::steady_clock::now();
    auto written = co_await file.write_at(offset, buffer);
    if (latencies != nullptr) {
      latencies->push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - started));
    }
    if (!written) {
      co_return orchfs::async::Result<std::uint64_t>::failure(written.error());
    }
    if (written.value() != buffer.size()) {
      co_return orchfs::async::Result<std::uint64_t>::failure(
          std::make_error_code(std::errc::io_error));
    }
    completed += written.value();
  }

  if (sync_after) {
    auto synced = co_await file.sync();
    if (!synced) {
      co_return orchfs::async::Result<std::uint64_t>::failure(synced.error());
    }
  }
  co_return orchfs::async::Result<std::uint64_t>::success(completed);
}

orchfs::async::Task<orchfs::async::Result<std::uint64_t>>
benchmark_read_stream(orchfs::async::File& file, std::span<std::byte> buffer,
                      std::size_t operations, std::uint64_t first_offset,
                      std::uint64_t offset_stride = 0,
                      std::vector<std::chrono::nanoseconds>* latencies =
                          nullptr) {
  if (offset_stride == 0) {
    offset_stride = buffer.size();
  }
  std::uint64_t completed = 0;
  for (std::size_t operation = 0; operation < operations; ++operation) {
    const auto offset = first_offset + operation * offset_stride;
    const auto started = std::chrono::steady_clock::now();
    auto read = co_await file.read_at(offset, buffer);
    if (latencies != nullptr) {
      latencies->push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - started));
    }
    if (!read) {
      co_return orchfs::async::Result<std::uint64_t>::failure(read.error());
    }
    if (read.value() != buffer.size()) {
      co_return orchfs::async::Result<std::uint64_t>::failure(
          std::make_error_code(std::errc::io_error));
    }
    completed += read.value();
  }
  co_return orchfs::async::Result<std::uint64_t>::success(completed);
}

struct BenchmarkSample {
  std::uint64_t bytes{};
  std::chrono::duration<double> elapsed{};
};

template <typename MakeTask>
BenchmarkSample run_benchmark_phase(orchfs::async::Runtime& runtime,
                                    std::size_t coroutine_count,
                                    MakeTask make_task) {
  std::vector<orchfs::async::JoinHandle<
      orchfs::async::Result<std::uint64_t>>>
      handles;
  handles.reserve(coroutine_count);

  const auto start = std::chrono::steady_clock::now();
  for (std::size_t coroutine = 0; coroutine < coroutine_count; ++coroutine) {
    auto submitted = runtime.submit(make_task(coroutine));
    if (!submitted) {
      throw std::system_error(submitted.error());
    }
    handles.push_back(std::move(submitted).value());
  }

  std::uint64_t bytes = 0;
  for (auto& handle : handles) {
    auto joined = std::move(handle).join();
    if (!joined) {
      throw std::system_error(joined.error());
    }
    auto result = std::move(joined).value();
    if (!result) {
      throw std::system_error(result.error());
    }
    bytes += result.value();
  }
  return {bytes, std::chrono::steady_clock::now() - start};
}

void print_benchmark_sample(std::string_view phase,
                            const BenchmarkSample& sample,
                            std::size_t coroutine_count,
                            std::size_t operations_per_stream,
                            std::size_t run_index,
                            const std::vector<std::vector<
                                std::chrono::nanoseconds>>& latencies) {
  const std::size_t block_size = benchmark_block_size();
  const double seconds = sample.elapsed.count();
  const double mebibytes = static_cast<double>(sample.bytes) / (1024.0 * 1024.0);
  const double operations = static_cast<double>(sample.bytes) / block_size;
  std::vector<std::chrono::nanoseconds> flattened;
  for (const auto& samples : latencies) {
    flattened.insert(flattened.end(), samples.begin(), samples.end());
  }
  double p99_microseconds = 0.0;
  if (!flattened.empty()) {
    const std::size_t percentile =
        (flattened.size() * 99 + 99) / 100 - 1;
    std::nth_element(flattened.begin(), flattened.begin() + percentile,
                     flattened.end());
    p99_microseconds =
        std::chrono::duration<double, std::micro>(flattened[percentile])
            .count();
  }
  std::printf(
      "orchfs_layered_benchmark layer=client_shm_rpc_kfs_e2e "
      "run=%zu phase=%.*s block_size=%zu streams=%zu qd=%zu coroutines=%zu "
      "operations_per_stream=%zu bytes=%llu seconds=%.6f MiB_per_s=%.2f "
      "IOPS=%.2f p99_us=%.2f latency_samples=%zu\n",
      run_index,
      static_cast<int>(phase.size()), phase.data(), block_size,
      benchmark_stream_count, coroutine_count, coroutine_count,
      operations_per_stream,
      static_cast<unsigned long long>(sample.bytes), seconds,
      mebibytes / seconds, operations / seconds, p99_microseconds,
      flattened.size());
}

struct RawReply {
  orchfs::async::IpcDescriptor descriptor;
  std::vector<std::byte> payload;
};

std::vector<std::byte> make_raw_request(
    orchfs::async::RpcRequest request, std::string_view path1 = {},
    std::string_view path2 = {}, std::span<const std::byte> data = {}) {
  request.schema_version = orchfs::async::kRpcSchemaVersion;
  request.path1_length = static_cast<std::uint32_t>(path1.size());
  request.path2_length = static_cast<std::uint32_t>(path2.size());
  request.data_length = static_cast<std::uint32_t>(data.size());
  std::vector<std::byte> payload(sizeof(request) + path1.size() + path2.size() +
                                 data.size());
  std::byte* cursor = payload.data();
  std::memcpy(cursor, &request, sizeof(request));
  cursor += sizeof(request);
  if (!path1.empty()) {
    std::memcpy(cursor, path1.data(), path1.size());
  }
  cursor += path1.size();
  if (!path2.empty()) {
    std::memcpy(cursor, path2.data(), path2.size());
  }
  cursor += path2.size();
  if (!data.empty()) {
    std::memcpy(cursor, data.data(), data.size());
  }
  return payload;
}

void raw_submit(orchfs::async::ClientTransport& transport, std::uint32_t lane,
                orchfs::async::Opcode opcode,
                std::vector<std::byte> payload) {
  orchfs::async::IpcDescriptor request;
  request.opcode = opcode;
  request.flags = orchfs::async::DescriptorFlag::request;
  if (!payload.empty()) {
    request.flags |= orchfs::async::DescriptorFlag::has_payload;
  }
  const auto error = transport.try_submit(lane, request, payload);
  if (error) {
    throw std::system_error(error);
  }
}

void raw_submit_retry(orchfs::async::ClientTransport& transport,
                      std::uint32_t lane, orchfs::async::Opcode opcode,
                      const std::vector<std::byte>& payload) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  for (;;) {
    orchfs::async::IpcDescriptor request;
    request.opcode = opcode;
    request.flags = orchfs::async::DescriptorFlag::request;
    if (!payload.empty()) {
      request.flags |= orchfs::async::DescriptorFlag::has_payload;
    }
    const auto error = transport.try_submit(lane, request, payload);
    if (!error) {
      return;
    }
    if (error != orchfs::async::make_error_code(
                     orchfs::async::TransportErrc::would_block)) {
      throw std::system_error(error);
    }
    require(std::chrono::steady_clock::now() < deadline,
            "raw RPC submission timeout");
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

RawReply raw_receive_eventually(orchfs::async::ClientTransport& transport,
                                std::uint32_t lane) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  for (;;) {
    RawReply reply;
    reply.payload.resize(4096);
    std::size_t payload_size = 0;
    auto error = transport.try_receive_completion(
        lane, reply.descriptor, reply.payload, payload_size);
    if (!error) {
      reply.payload.resize(payload_size);
      return reply;
    }
    if (error != orchfs::async::make_error_code(
                     orchfs::async::TransportErrc::would_block)) {
      throw std::system_error(error);
    }
    require(std::chrono::steady_clock::now() < deadline,
            "raw RPC completion timeout");
    bool should_wait = false;
    error = transport.prepare_completion_wait(lane, should_wait);
    if (error) {
      throw std::system_error(error);
    }
    if (!should_wait) {
      continue;
    }
    pollfd completion_fd{transport.completion_event_fd(lane), POLLIN, 0};
    int poll_result;
    do {
      poll_result = ::poll(&completion_fd, 1, 100);
    } while (poll_result < 0 && errno == EINTR);
    transport.disarm_completion_wait(lane);
    require(poll_result >= 0, "raw RPC completion poll failed");
    if (poll_result == 1 && (completion_fd.revents & POLLIN) != 0) {
      std::uint64_t notifications = 0;
      error =
          transport.drain_completion_notifications(lane, notifications);
      if (error) {
        throw std::system_error(error);
      }
    }
  }
}

void wait_for_completion_notifications(
    orchfs::async::ClientTransport& transport, std::uint32_t lane,
    std::uint64_t expected) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  std::uint64_t observed = 0;
  while (observed < expected) {
    require(std::chrono::steady_clock::now() < deadline,
            "completion ring did not fill");
    pollfd completion_fd{transport.completion_event_fd(lane), POLLIN, 0};
    int poll_result;
    do {
      poll_result = ::poll(&completion_fd, 1, 100);
    } while (poll_result < 0 && errno == EINTR);
    require(poll_result >= 0, "completion ring poll failed");
    if (poll_result == 0 || (completion_fd.revents & POLLIN) == 0) {
      continue;
    }
    std::uint64_t notifications = 0;
    const auto error =
        transport.drain_completion_notifications(lane, notifications);
    if (error) {
      throw std::system_error(error);
    }
    observed += notifications;
  }
  transport.disarm_completion_wait(lane);
}

RawReply raw_rpc(orchfs::async::ClientTransport& transport,
                 orchfs::async::Opcode opcode,
                 std::vector<std::byte> payload, std::uint32_t lane = 0) {
  raw_submit(transport, lane, opcode, std::move(payload));
  // eventfd notifications are readiness hints rather than a one-to-one queue:
  // a prior completion can leave a coalesced notification behind after its CQ
  // entry has already been consumed. Retry the ring until the requested reply
  // is actually visible.
  return raw_receive_eventually(transport, lane);
}

orchfs::async::ClientTransport connect_raw(
    const std::string& endpoint, orchfs::async::TransportConfig config) {
  std::error_code error;
  auto transport =
      orchfs::async::ClientTransport::connect(endpoint, config, error);
  if (error) {
    throw std::system_error(error);
  }
  require(static_cast<bool>(transport), "raw transport connect failed");
  return transport;
}

orchfs::async::ClientTransport connect_raw(const std::string& endpoint) {
  return connect_raw(
      endpoint,
      {.lane_count = 2, .ring_capacity = 8, .data_slot_size = 4096});
}

int connect_without_hello(const std::string& endpoint) {
  const int fd = ::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    throw std::system_error(errno, std::generic_category());
  }
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  require(endpoint.size() < sizeof(address.sun_path),
          "control endpoint is too long");
  std::memcpy(address.sun_path, endpoint.data(), endpoint.size());
  address.sun_path[endpoint.size()] = '\0';
  const auto length = static_cast<socklen_t>(
      offsetof(sockaddr_un, sun_path) + endpoint.size() + 1U);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&address), length) != 0) {
    const int error = errno;
    ::close(fd);
    throw std::system_error(error, std::generic_category());
  }
  return fd;
}

orchfs::async::RemoteHandle raw_open(
    orchfs::async::ClientTransport& transport, std::string_view path,
    int flags = O_CREAT | O_RDWR, std::uint32_t lane = 0) {
  orchfs::async::RpcRequest request;
  request.open_flags = flags;
  request.mode = 0644;
  const auto reply = raw_rpc(transport, orchfs::async::Opcode::open,
                             make_raw_request(request, path), lane);
  require(reply.descriptor.status == 0, "raw open failed");
  return reply.descriptor.result_length;
}

void raw_close(orchfs::async::ClientTransport& transport,
               orchfs::async::RemoteHandle handle) {
  orchfs::async::RpcRequest request;
  request.handle = handle;
  const auto reply = raw_rpc(transport, orchfs::async::Opcode::close,
                             make_raw_request(request));
  require(reply.descriptor.status == 0, "raw close failed");
}

orchfs::async::RemoteHandle raw_open_directory(
    orchfs::async::ClientTransport& transport, std::string_view path,
    std::uint32_t lane = 0) {
  orchfs::async::RpcRequest request;
  const auto reply = raw_rpc(
      transport, orchfs::async::Opcode::open_directory,
      make_raw_request(request, path), lane);
  require(reply.descriptor.status == 0,
          "raw open_directory failed");
  return reply.descriptor.result_length;
}

void raw_close_directory(orchfs::async::ClientTransport& transport,
                         orchfs::async::RemoteHandle handle,
                         std::uint32_t lane = 0) {
  orchfs::async::RpcRequest request;
  request.handle = handle;
  const auto reply = raw_rpc(
      transport, orchfs::async::Opcode::close_directory,
      make_raw_request(request), lane);
  require(reply.descriptor.status == 0,
          "raw close_directory failed");
}

orchfs::async::RpcDirEntry decode_one_directory_entry(
    const RawReply& reply) {
  require(reply.descriptor.status == 0 &&
              reply.descriptor.result_length == 1 &&
              reply.payload.size() == sizeof(orchfs::async::RpcDirEntry),
          "raw directory read returned no entry");
  orchfs::async::RpcDirEntry entry{};
  std::memcpy(&entry, reply.payload.data(), sizeof(entry));
  return entry;
}

orchfs::async::RpcDirEntry raw_read_one_directory_entry(
    orchfs::async::ClientTransport& transport,
    orchfs::async::RemoteHandle handle, std::uint32_t lane) {
  orchfs::async::RpcRequest request;
  request.handle = handle;
  request.length = 1;
  const auto reply = raw_rpc(
      transport, orchfs::async::Opcode::read_directory_batch,
      make_raw_request(request), lane);
  return decode_one_directory_entry(reply);
}

orchfs::async::RpcFileStat raw_stat(
    orchfs::async::ClientTransport& transport,
    orchfs::async::RemoteHandle handle) {
  orchfs::async::RpcRequest request;
  request.handle = handle;
  const auto reply = raw_rpc(transport, orchfs::async::Opcode::stat_handle,
                             make_raw_request(request));
  require(reply.descriptor.status == 0 &&
              reply.payload.size() == sizeof(orchfs::async::RpcFileStat),
          "raw fstat failed");
  orchfs::async::RpcFileStat value;
  std::memcpy(&value, reply.payload.data(), sizeof(value));
  return value;
}

void submit_stat_burst(orchfs::async::ClientTransport& transport,
                       orchfs::async::RemoteHandle handle) {
  orchfs::async::RpcRequest request;
  request.handle = handle;
  const auto payload = make_raw_request(request);
  bool should_wait = false;
  auto error = transport.prepare_completion_wait(0, should_wait);
  if (error) {
    throw std::system_error(error);
  }
  require(should_wait, "completion ring was not empty before stat burst");
  for (int index = 0; index < 3; ++index) {
    raw_submit_retry(transport, 0, orchfs::async::Opcode::stat_handle,
                     payload);
  }
  wait_for_completion_notifications(transport, 0, 2);
  // The first two replies now occupy the entire CQ. Give the server I/O loop
  // time to exercise the would_block retry path for the third non-empty reply.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
}

void exercise_completion_backpressure(const std::string& endpoint) {
  auto transport = connect_raw(
      endpoint,
      {.lane_count = 1, .ring_capacity = 2, .data_slot_size = 4096});
  const auto handle = raw_open(transport, "/completion-backpressure");
  submit_stat_burst(transport, handle);
  for (int index = 0; index < 3; ++index) {
    const auto reply = raw_receive_eventually(transport, 0);
    require(reply.descriptor.status == 0 &&
                reply.payload.size() == sizeof(orchfs::async::RpcFileStat),
            "CQ retry lost a completion payload");
  }
  raw_close(transport, handle);
}

void exercise_cached_directory_dispatch(
    const std::string& endpoint, orchfs::async::Runtime& server_runtime) {
  const std::string relative_path = "/l2-cache-dispatch";
  const std::string fixture = root_path + relative_path;
  std::error_code cleanup_error;
  std::filesystem::remove_all(fixture, cleanup_error);
  require(std::filesystem::create_directory(fixture),
          "cached-directory fixture creation failed");
  for (const char* name : {"first", "second", "third"}) {
    const int fd = ::open((fixture + "/" + name).c_str(),
                          O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0644);
    require(fd >= 0 && ::close(fd) == 0,
            "cached-directory child creation failed");
  }

  auto transport = connect_raw(
      endpoint,
      {.lane_count = 3, .ring_capacity = 8, .data_slot_size = 4096});
  struct stat directory_stat {};
  require(::stat(fixture.c_str(), &directory_stat) == 0,
          "cached-directory fixture stat failed");
  const std::size_t inode_owner = server_runtime.owner_for(
      static_cast<std::uint64_t>(directory_stat.st_ino));
  std::array<std::uint32_t, 2> requester_lanes{};
  std::size_t requester_count = 0;
  for (std::uint32_t lane = 0; lane < 3 && requester_count < 2; ++lane) {
    if (lane != inode_owner) {
      requester_lanes[requester_count++] = lane;
    }
  }
  require(requester_count == requester_lanes.size(),
          "cached-directory test found too few requester lanes");

  auto handle = raw_open_directory(transport, relative_path);
  reset_directory_cache_observation(
      DirectoryCacheBehavior::pause_first_then_hit);
  orchfs::async::RpcRequest concurrent_read;
  concurrent_read.handle = handle;
  concurrent_read.length = 1;
  const auto concurrent_payload = make_raw_request(concurrent_read);
  raw_submit(transport, requester_lanes[0],
             orchfs::async::Opcode::read_directory_batch,
             concurrent_payload);
  const auto contended_pause_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!cached_directory_pause_entered.load(std::memory_order_acquire)) {
    require(std::chrono::steady_clock::now() < contended_pause_deadline,
            "first cached directory read did not reach its pause");
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  DirectoryCachePauseRelease contended_pause_release;
  raw_submit(transport, requester_lanes[1],
             orchfs::async::Opcode::read_directory_batch,
             concurrent_payload);
  cached_directory_pause_release.store(true, std::memory_order_release);
  const auto first_lane_entry = decode_one_directory_entry(
      raw_receive_eventually(transport, requester_lanes[0]));
  const auto second_lane_entry = decode_one_directory_entry(
      raw_receive_eventually(transport, requester_lanes[1]));
  std::array<std::int64_t, 2> contended_offsets{
      first_lane_entry.offset, second_lane_entry.offset};
  std::sort(contended_offsets.begin(), contended_offsets.end());
  std::array<std::size_t, 2> contended_workers{
      cached_directory_workers[0].load(std::memory_order_acquire),
      cached_directory_workers[1].load(std::memory_order_acquire)};
  std::sort(contended_workers.begin(), contended_workers.end());
  auto expected_workers = requester_lanes;
  std::sort(expected_workers.begin(), expected_workers.end());
  require(cached_directory_call_count.load(std::memory_order_acquire) == 2 &&
              contended_workers[0] == expected_workers[0] &&
              contended_workers[1] == expected_workers[1] &&
              cached_directory_cursors[0].load(std::memory_order_acquire) ==
                  512 &&
              cached_directory_cursors[1].load(std::memory_order_acquire) ==
                  768 &&
              contended_offsets[0] == 768 && contended_offsets[1] == 1024 &&
              cold_directory_call_count.load(std::memory_order_acquire) == 0,
          "contended cached reads moved workers or duplicated a cursor");
  raw_close_directory(transport, handle);

  const auto first_handle = raw_open_directory(transport, relative_path);
  const auto second_handle = raw_open_directory(transport, relative_path);
  reset_directory_cache_observation(DirectoryCacheBehavior::hit);
  orchfs::async::RpcRequest first_handle_read;
  first_handle_read.handle = first_handle;
  first_handle_read.length = 1;
  orchfs::async::RpcRequest second_handle_read = first_handle_read;
  second_handle_read.handle = second_handle;
  raw_submit(transport, requester_lanes[0],
             orchfs::async::Opcode::read_directory_batch,
             make_raw_request(first_handle_read));
  raw_submit(transport, requester_lanes[1],
             orchfs::async::Opcode::read_directory_batch,
             make_raw_request(second_handle_read));
  const auto independent_first = decode_one_directory_entry(
      raw_receive_eventually(transport, requester_lanes[0]));
  const auto independent_second = decode_one_directory_entry(
      raw_receive_eventually(transport, requester_lanes[1]));
  std::array<std::size_t, 2> independent_workers{
      cached_directory_workers[0].load(std::memory_order_acquire),
      cached_directory_workers[1].load(std::memory_order_acquire)};
  std::sort(independent_workers.begin(), independent_workers.end());
  require(cached_directory_call_count.load(std::memory_order_acquire) == 2 &&
              independent_workers[0] == expected_workers[0] &&
              independent_workers[1] == expected_workers[1] &&
              cached_directory_cursors[0].load(std::memory_order_acquire) ==
                  512 &&
              cached_directory_cursors[1].load(std::memory_order_acquire) ==
                  512 &&
              independent_first.offset == 768 &&
              independent_second.offset == 768 &&
              cold_directory_call_count.load(std::memory_order_acquire) == 0,
          "independent cached handles did not retain requester workers");
  raw_close_directory(transport, first_handle);
  raw_close_directory(transport, second_handle);

  handle = raw_open_directory(transport, relative_path);
  reset_directory_cache_observation(DirectoryCacheBehavior::miss);
  const auto cold_first = raw_read_one_directory_entry(
      transport, handle, requester_lanes[0]);
  directory_cache_behavior.store(DirectoryCacheBehavior::hit,
                                 std::memory_order_release);
  const auto warm_second = raw_read_one_directory_entry(
      transport, handle, requester_lanes[1]);
  require(cached_directory_call_count.load(std::memory_order_acquire) == 2 &&
              cached_directory_workers[0].load(std::memory_order_acquire) ==
                  requester_lanes[0] &&
              cached_directory_workers[1].load(std::memory_order_acquire) ==
                  requester_lanes[1] &&
              cached_directory_cursors[0].load(std::memory_order_acquire) ==
                  512 &&
              cached_directory_cursors[1].load(std::memory_order_acquire) ==
                  static_cast<std::uint64_t>(cold_first.offset) &&
              cold_directory_call_count.load(std::memory_order_acquire) == 1 &&
              cold_directory_cursor.load(std::memory_order_acquire) == 512 &&
              cold_directory_worker.load(std::memory_order_acquire) ==
                  inode_owner &&
              cold_first.offset == 768 && warm_second.offset == 1024,
          "cold retry or subsequent cached hit advanced the cursor twice");
  raw_close_directory(transport, handle);

  handle = raw_open_directory(transport, relative_path);
  reset_directory_cache_observation(
      DirectoryCacheBehavior::pause_then_miss);
  const std::uint32_t read_lane = requester_lanes[0] == 0
      ? requester_lanes[1]
      : requester_lanes[0];
  orchfs::async::RpcRequest read_request;
  read_request.handle = handle;
  read_request.length = 1;
  raw_submit(transport, read_lane,
             orchfs::async::Opcode::read_directory_batch,
             make_raw_request(read_request));
  const auto pause_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!cached_directory_pause_entered.load(std::memory_order_acquire)) {
    require(std::chrono::steady_clock::now() < pause_deadline,
            "cached directory miss did not reach its pause");
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  DirectoryCachePauseRelease pause_release_guard;

  orchfs::async::RpcRequest close_request;
  close_request.handle = handle;
  raw_submit(transport, 0, orchfs::async::Opcode::close_directory,
             make_raw_request(close_request));
  const std::uint32_t probe_lane = read_lane == 1 ? 2 : 1;
  orchfs::async::RpcRequest probe_request;
  probe_request.handle = handle;
  probe_request.length = 1;
  const auto closing_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  bool marked_closing = false;
  for (;;) {
    const auto probe = raw_rpc(
        transport, orchfs::async::Opcode::read_at,
        make_raw_request(probe_request), probe_lane);
    if (probe.descriptor.status == -EBADF) {
      marked_closing = true;
      break;
    }
    if (probe.descriptor.status != -EISDIR ||
        std::chrono::steady_clock::now() >= closing_deadline) {
      break;
    }
  }
  require(marked_closing,
          "close request did not mark the directory handle closing");
  cached_directory_pause_release.store(true, std::memory_order_release);

  const auto close_reply = raw_receive_eventually(transport, 0);
  require(close_reply.descriptor.status == 0,
          "close did not win the cached-miss lifecycle race");
  const auto read_reply = raw_receive_eventually(transport, read_lane);
  require(read_reply.descriptor.status == -EBADF &&
              cold_directory_call_count.load(std::memory_order_acquire) == 0,
          "cached miss retried after its directory handle closed");

  reset_directory_cache_observation(DirectoryCacheBehavior::miss);
  std::filesystem::remove_all(fixture, cleanup_error);
  require(!cleanup_error, "cached-directory fixture cleanup failed");
}

orchfs::async::ClientTransport make_saturated_session(
    const std::string& endpoint) {
  auto transport = connect_raw(
      endpoint,
      {.lane_count = 1, .ring_capacity = 2, .data_slot_size = 4096});
  const auto handle = raw_open(transport, "/saturated-on-server-stop");
  submit_stat_burst(transport, handle);
  return transport;
}

void exercise_close_capture_race(
    orchfs::async::ClientTransport& transport) {
  for (int iteration = 0; iteration < 64; ++iteration) {
    const std::string original_path =
        "/capture-race-original-" + std::to_string(iteration);
    const auto original = raw_open(transport, original_path);
    const auto original_stat = raw_stat(transport, original);

    orchfs::async::RpcRequest close_request;
    close_request.handle = original;
    orchfs::async::RpcRequest stat_request;
    stat_request.handle = original;
    // Different lanes let both Runtime roots capture/schedule independently.
    // If stat captures first but close wins lifecycle-write, stat must return
    // EBADF rather than touching a subsequently reused legacy descriptor.
    raw_submit(transport, 0, orchfs::async::Opcode::stat_handle,
               make_raw_request(stat_request));
    raw_submit(transport, 1, orchfs::async::Opcode::close,
               make_raw_request(close_request));
    const auto close_reply = raw_receive_eventually(transport, 1);
    require(close_reply.descriptor.status == 0,
            "capture-race close failed");

    const std::string replacement_path =
        "/capture-race-replacement-" + std::to_string(iteration);
    const auto replacement =
        raw_open(transport, replacement_path, O_CREAT | O_RDWR, 1);
    const auto stat_reply = raw_receive_eventually(transport, 0);
    if (stat_reply.descriptor.status == 0) {
      require(stat_reply.payload.size() ==
                  sizeof(orchfs::async::RpcFileStat),
              "capture-race stat payload malformed");
      orchfs::async::RpcFileStat raced_stat;
      std::memcpy(&raced_stat, stat_reply.payload.data(), sizeof(raced_stat));
      require(raced_stat.inode == original_stat.inode,
              "captured handle observed a reused legacy fd");
    } else {
      require(stat_reply.descriptor.status == -EBADF,
              "capture-race stat returned an unexpected error");
    }
    raw_close(transport, replacement);
  }
}

void exercise_raw_openat_and_disconnect(const std::string& endpoint) {
  auto transport = connect_raw(endpoint);
  const auto file_handle = raw_open(transport, "/raw-file");

  orchfs::async::RpcRequest invalid_io;
  invalid_io.handle = file_handle;
  invalid_io.offset = -1;
  invalid_io.length = 1;
  auto reply = raw_rpc(transport, orchfs::async::Opcode::read_at,
                       make_raw_request(invalid_io));
  require(reply.descriptor.status == -EINVAL,
          "negative positioned read reached the legacy core");
  const std::array<std::byte, 1> invalid_write{std::byte{0x5a}};
  reply = raw_rpc(transport, orchfs::async::Opcode::write_at,
                  make_raw_request(invalid_io, {}, {}, invalid_write));
  require(reply.descriptor.status == -EINVAL,
          "negative positioned write reached the legacy core");
  invalid_io.offset = std::numeric_limits<std::int64_t>::max();
  invalid_io.length = 2;
  reply = raw_rpc(transport, orchfs::async::Opcode::read_at,
                  make_raw_request(invalid_io));
  require(reply.descriptor.status == -EOVERFLOW,
          "overflowing positioned I/O range was accepted");

  orchfs::async::RpcRequest open_at;
  open_at.handle = std::numeric_limits<orchfs::async::RemoteHandle>::max();
  open_at.open_flags = O_CREAT | O_RDWR;
  open_at.mode = 0644;
  reply = raw_rpc(transport, orchfs::async::Opcode::open_at,
                  make_raw_request(open_at, "relative-invalid"));
  require(reply.descriptor.status == -EBADF,
          "relative open_at accepted an invalid handle");

  open_at.handle = file_handle;
  reply = raw_rpc(transport, orchfs::async::Opcode::open_at,
                  make_raw_request(open_at, "relative-nondirectory"));
  require(reply.descriptor.status == -ENOTDIR,
          "relative open_at accepted a non-directory handle");

  open_at.handle = std::numeric_limits<orchfs::async::RemoteHandle>::max();
  reply = raw_rpc(transport, orchfs::async::Opcode::open_at,
                  make_raw_request(open_at, "/absolute-openat"));
  require(reply.descriptor.status == 0,
          "absolute open_at incorrectly validated dirfd");
  raw_close(transport, reply.descriptor.result_length);

  reply = raw_rpc(transport, orchfs::async::Opcode::open_at,
                  make_raw_request(open_at, ""));
  require(reply.descriptor.status == -ENOENT,
          "empty open_at path reached the legacy core");

  orchfs::async::RpcRequest missing;
  missing.open_flags = O_RDONLY;
  reply = raw_rpc(transport, orchfs::async::Opcode::open,
                  make_raw_request(missing, "/definitely-missing"));
  require(reply.descriptor.status == -ENOENT,
          "missing open did not return ENOENT");

  raw_close(transport, file_handle);
  exercise_close_capture_race(transport);
  (void)raw_open(transport, "/abandoned-on-disconnect");
  // Transport destruction is intentional: the server must run the same
  // once-only cleanup used by explicit shutdown.
}

struct SharedLibraryCloser {
  void operator()(void* library) const noexcept {
    if (library != nullptr) {
      (void)::dlclose(library);
    }
  }
};

template <typename Function>
Function wrapper_symbol(void* library, const char* name) {
  (void)::dlerror();
  void* address = ::dlsym(library, name);
  const char* error = ::dlerror();
  require(error == nullptr && address != nullptr,
          std::string("dlsym failed for ") + name +
              (error == nullptr ? "" : std::string(": ") + error));
  Function function{};
  static_assert(sizeof(function) == sizeof(address));
  std::memcpy(&function, &address, sizeof(function));
  return function;
}

struct RemoveTree {
  std::filesystem::path path;

  ~RemoveTree() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }
};

struct RestoreWorkingDirectory {
  int fd{-1};

  ~RestoreWorkingDirectory() {
    if (fd >= 0) {
      (void)::fchdir(fd);
      (void)::close(fd);
    }
  }
};

int run_wrapper_client(const std::string& endpoint) {
  try {
    for (int retry = 0; retry < 200 && ::access(endpoint.c_str(), F_OK) != 0;
         ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    require(::access(endpoint.c_str(), F_OK) == 0,
            "wrapper client timed out waiting for server");
    require(::setenv("ORCHFS_ASYNC_ENDPOINT", endpoint.c_str(), 1) == 0,
            "setenv(ORCHFS_ASYNC_ENDPOINT) failed");
    require(::setenv("ORCHFS_CLIENT_WORKERS", "4", 1) == 0,
            "setenv(ORCHFS_CLIENT_WORKERS) failed");
    require(::setenv("ORCHFS_IPC_RING_CAPACITY", "64", 1) == 0,
            "setenv(ORCHFS_IPC_RING_CAPACITY) failed");
    require(::setenv("ORCHFS_IPC_DATA_SLOT_SIZE", "4096", 1) == 0,
            "setenv(ORCHFS_IPC_DATA_SLOT_SIZE) failed");

    void* loaded = ::dlopen(ORCHFS_WRAPPER_PATH, RTLD_NOW | RTLD_LOCAL);
    const char* load_error = loaded == nullptr ? ::dlerror() : nullptr;
    require(loaded != nullptr,
            std::string("dlopen wrapper failed") +
                (load_error == nullptr ? "" : std::string(": ") + load_error));
    std::unique_ptr<void, SharedLibraryCloser> library(loaded);

    using Open = int (*)(const char*, int, ...);
    using OpenAt = int (*)(int, const char*, int, ...);
    using Close = int (*)(int);
    using Pread = ssize_t (*)(int, void*, std::size_t, off_t);
    using Pwrite = ssize_t (*)(int, const void*, std::size_t, off_t);
    using Read = ssize_t (*)(int, void*, std::size_t);
    using Write = ssize_t (*)(int, const void*, std::size_t);
    using Lseek = off_t (*)(int, off_t, int);
    using Fsync = int (*)(int);
    using Mkdir = int (*)(const char*, mode_t);
    using Unlink = int (*)(const char*);
    using Rmdir = int (*)(const char*);
    using Rename = int (*)(const char*, const char*);
    using OpenDirectory = DIR* (*)(const char*);
    using ReadDirectory = struct dirent* (*)(DIR*);
    using AdapterShutdown = void (*)();
    using AdapterPeakInflight = std::size_t (*)();
    const auto wrapped_open = wrapper_symbol<Open>(loaded, "open");
    const auto wrapped_openat = wrapper_symbol<OpenAt>(loaded, "openat");
    const auto wrapped_close = wrapper_symbol<Close>(loaded, "close");
    const auto wrapped_pread = wrapper_symbol<Pread>(loaded, "pread");
    const auto wrapped_pwrite = wrapper_symbol<Pwrite>(loaded, "pwrite");
    const auto wrapped_read = wrapper_symbol<Read>(loaded, "read");
    const auto wrapped_write = wrapper_symbol<Write>(loaded, "write");
    const auto wrapped_lseek = wrapper_symbol<Lseek>(loaded, "lseek");
    const auto wrapped_fsync = wrapper_symbol<Fsync>(loaded, "fsync");
    const auto wrapped_mkdir = wrapper_symbol<Mkdir>(loaded, "mkdir");
    const auto wrapped_unlink = wrapper_symbol<Unlink>(loaded, "unlink");
    const auto wrapped_rmdir = wrapper_symbol<Rmdir>(loaded, "rmdir");
    const auto wrapped_rename = wrapper_symbol<Rename>(loaded, "rename");
    const auto wrapped_opendir =
        wrapper_symbol<OpenDirectory>(loaded, "opendir");
    const auto wrapped_readdir =
        wrapper_symbol<ReadDirectory>(loaded, "readdir");
    const auto adapter_shutdown = wrapper_symbol<AdapterShutdown>(
        loaded, "orchfs_async_adapter_shutdown");
    const auto adapter_peak_inflight = wrapper_symbol<AdapterPeakInflight>(
        loaded, "orchfs_async_adapter_peak_inflight");

    const int fsync_fd = wrapped_open(
        "\\/adapter-fsync", O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
    require(fsync_fd >= 1048576 && wrapped_pwrite(fsync_fd, "F", 1, 0) == 1 &&
                wrapped_fsync(fsync_fd) == 0 && wrapped_close(fsync_fd) == 0 &&
                wrapped_unlink("\\/adapter-fsync") == 0,
            "wrapper fsync did not complete its explicit sync RPC");

    require(wrapped_mkdir("\\/adapter-openat-directory", 0755) == 0,
            "wrapper mkdir fixture failed");
    const int directory =
        wrapped_open("\\/adapter-openat-directory", O_RDONLY | O_CLOEXEC);
    require(directory >= 1048576,
            "plain directory open did not return a virtual descriptor");
    const int child = wrapped_openat(
        directory, "child", O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0644);
    require(child >= 1048576,
            "openat rejected a directory opened without O_DIRECTORY");
    require(wrapped_close(child) == 0 && wrapped_close(directory) == 0,
            "wrapper directory descriptor close failed");
    struct stat child_stat {};
    require(::stat((root_path + "/adapter-openat-directory/child").c_str(),
                   &child_stat) == 0 &&
                S_ISREG(child_stat.st_mode),
            "wrapper openat created no file under the anchored directory");

    const int regular = wrapped_open("\\/adapter-openat-regular",
                                     O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC,
                                     0644);
    require(regular >= 1048576,
            "wrapper regular-file fixture open failed");
    errno = 0;
    const int rejected = wrapped_openat(
        regular, "child", O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0644);
    const int rejected_error = errno;
    require(rejected == -1 && rejected_error == ENOTDIR,
            "regular virtual descriptor was accepted as an openat dirfd");
    require(wrapped_close(regular) == 0,
            "wrapper regular descriptor close failed");
    require(wrapped_unlink("\\/adapter-openat-directory/child") == 0 &&
                wrapped_rmdir("\\/adapter-openat-directory") == 0 &&
                wrapped_unlink("\\/adapter-openat-regular") == 0,
            "wrapper openat fixture cleanup failed");

    const auto host_directory =
        std::filesystem::temp_directory_path() /
        ("orchfs-wrapper-rename-" + std::to_string(::getpid()));
    std::error_code cleanup_error;
    std::filesystem::remove_all(host_directory, cleanup_error);
    require(std::filesystem::create_directory(host_directory),
            "host rename sandbox creation failed");
    RemoveTree remove_host_directory{host_directory};
    RestoreWorkingDirectory restore_cwd{
        ::open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
    require(restore_cwd.fd >= 0, "saving cwd failed");
    require(::chdir(host_directory.c_str()) == 0,
            "entering host rename sandbox failed");
    constexpr char source[] = "host-only-rename-source";
    constexpr char target[] = "host-only-rename-target";
    const int host_file =
        ::open(source, O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0644);
    require(host_file >= 0 && ::close(host_file) == 0,
            "host-only rename fixture creation failed");
    errno = 0;
    const int rename_result = wrapped_rename(source, target);
    const int rename_error = errno;
    require(rename_result == -1 && rename_error == ENOENT,
            "missing relative OrchFS rename was retried in the host namespace");
    require(::access(source, F_OK) == 0 && ::access(target, F_OK) != 0 &&
                errno == ENOENT,
            "failed OrchFS rename mutated the host namespace");
    require(::unlink(source) == 0, "host rename fixture cleanup failed");

    constexpr std::size_t adapter_thread_count = 64;
    constexpr std::size_t adapter_block_size = 4096;
    auto run_parallel = [](auto operation) {
      std::atomic<std::size_t> ready{0};
      std::atomic<bool> start{false};
      std::vector<std::thread> threads;
      threads.reserve(adapter_thread_count);
      for (std::size_t index = 0; index < adapter_thread_count; ++index) {
        threads.emplace_back([&, index] {
          ready.fetch_add(1, std::memory_order_release);
          start.wait(false, std::memory_order_acquire);
          operation(index);
        });
      }
      while (ready.load(std::memory_order_acquire) != adapter_thread_count) {
        std::this_thread::yield();
      }
      start.store(true, std::memory_order_release);
      start.notify_all();
      for (auto& thread : threads) {
        thread.join();
      }
    };

    std::array<int, adapter_thread_count> parallel_fds{};
    std::array<std::string, adapter_thread_count> parallel_paths{};
    for (std::size_t index = 0; index < adapter_thread_count; ++index) {
      parallel_paths[index] =
          "\\/adapter-concurrency-" + std::to_string(index);
      parallel_fds[index] =
          wrapped_open(parallel_paths[index].c_str(),
                       O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
      require(parallel_fds[index] >= 1048576,
              "parallel adapter fixture open failed");
    }
    std::array<std::vector<std::byte>, adapter_thread_count> parallel_blocks;
    std::array<ssize_t, adapter_thread_count> parallel_results{};
    std::array<int, adapter_thread_count> parallel_errors{};
    for (std::size_t index = 0; index < adapter_thread_count; ++index) {
      parallel_blocks[index].assign(
          adapter_block_size,
          static_cast<std::byte>(static_cast<unsigned char>(index + 1)));
    }
    run_parallel([&](std::size_t index) {
      parallel_results[index] =
          wrapped_pwrite(parallel_fds[index], parallel_blocks[index].data(),
                         parallel_blocks[index].size(), 0);
      parallel_errors[index] = errno;
    });
    require(adapter_peak_inflight() >= adapter_thread_count,
            "POSIX adapter serialized parallel positioned writes");
    for (std::size_t index = 0; index < adapter_thread_count; ++index) {
      require(parallel_results[index] ==
                  static_cast<ssize_t>(parallel_blocks[index].size()),
              std::string("parallel adapter pwrite failed: ") +
                  std::strerror(parallel_errors[index]));
      std::vector<std::byte> contents(adapter_block_size);
      require(wrapped_pread(parallel_fds[index], contents.data(), contents.size(),
                            0) == static_cast<ssize_t>(contents.size()) &&
                  contents == parallel_blocks[index],
              "parallel adapter pwrite readback mismatch");
      require(wrapped_close(parallel_fds[index]) == 0,
              "parallel adapter fixture close failed");
      require(wrapped_unlink(parallel_paths[index].c_str()) == 0,
              "parallel adapter fixture cleanup failed");
    }

    constexpr char positioned_path[] = "\\/adapter-positioned-shared-fd";
    const int positioned_fd =
        wrapped_open(positioned_path,
                     O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
    require(positioned_fd >= 1048576,
            "shared positioned adapter fixture open failed");
    std::vector<std::byte> positioned_seed(
        adapter_thread_count * adapter_block_size, std::byte{0});
    require(wrapped_pwrite(positioned_fd, positioned_seed.data(),
                           positioned_seed.size(), 0) ==
                static_cast<ssize_t>(positioned_seed.size()),
            "shared positioned adapter fixture seed failed");
    std::array<std::vector<std::byte>, adapter_thread_count> positioned_blocks;
    std::array<ssize_t, adapter_thread_count> positioned_results{};
    for (std::size_t index = 0; index < adapter_thread_count; ++index) {
      positioned_blocks[index].assign(
          adapter_block_size,
          static_cast<std::byte>(static_cast<unsigned char>(index + 17)));
    }
    run_parallel([&](std::size_t index) {
      positioned_results[index] = wrapped_pwrite(
          positioned_fd, positioned_blocks[index].data(),
          positioned_blocks[index].size(),
          static_cast<off_t>(index * adapter_block_size));
    });
    for (std::size_t index = 0; index < adapter_thread_count; ++index) {
      require(positioned_results[index] ==
                  static_cast<ssize_t>(positioned_blocks[index].size()),
              "same-fd concurrent pwrite failed");
    }
    std::array<std::vector<std::byte>, adapter_thread_count> positioned_reads;
    run_parallel([&](std::size_t index) {
      positioned_reads[index].resize(adapter_block_size);
      positioned_results[index] = wrapped_pread(
          positioned_fd, positioned_reads[index].data(),
          positioned_reads[index].size(),
          static_cast<off_t>(index * adapter_block_size));
    });
    for (std::size_t index = 0; index < adapter_thread_count; ++index) {
      require(positioned_results[index] ==
                      static_cast<ssize_t>(positioned_reads[index].size()) &&
                  positioned_reads[index] == positioned_blocks[index],
              "same-fd concurrent pread readback mismatch");
    }
    require(wrapped_close(positioned_fd) == 0 &&
                wrapped_unlink(positioned_path) == 0,
            "shared positioned adapter fixture cleanup failed");

    constexpr char append_path[] = "\\/adapter-implicit-append";
    const int append_fd = wrapped_open(
        append_path, O_CREAT | O_TRUNC | O_RDWR | O_APPEND | O_CLOEXEC, 0644);
    require(append_fd >= 1048576 && wrapped_write(append_fd, "S", 1) == 1,
            "implicit append adapter fixture seed failed");
    std::array<ssize_t, 2> append_results{};
    std::array<std::thread, 2> append_threads;
    for (std::size_t index = 0; index < append_threads.size(); ++index) {
      append_threads[index] = std::thread([&, index] {
        const char value = index == 0 ? 'L' : 'R';
        ssize_t completed = 0;
        for (std::size_t write_index = 0; write_index < 64; ++write_index) {
          const ssize_t result = wrapped_write(append_fd, &value, 1);
          if (result != 1) {
            completed = -1;
            break;
          }
          ++completed;
        }
        append_results[index] = completed;
      });
    }
    for (auto& thread : append_threads) {
      thread.join();
    }
    require(append_results[0] == 64 && append_results[1] == 64,
            "same-fd concurrent append failed");
    require(wrapped_lseek(append_fd, 0, SEEK_SET) == 0,
            "implicit append rewind failed");
    std::array<char, 129> append_contents{};
    require(wrapped_read(append_fd, append_contents.data(),
                         append_contents.size()) ==
                static_cast<ssize_t>(append_contents.size()),
            "implicit append readback failed");
    require(append_contents[0] == 'S' &&
                std::count(append_contents.begin() + 1, append_contents.end(),
                           'L') == 64 &&
                std::count(append_contents.begin() + 1, append_contents.end(),
                           'R') == 64,
            "implicit append ordering lost data");
    require(wrapped_close(append_fd) == 0 &&
                wrapped_unlink(append_path) == 0,
            "implicit append adapter fixture cleanup failed");

    const auto wait_for_marker = [](const std::string& marker) {
      for (int retry = 0; retry < 500 && ::access(marker.c_str(), F_OK) != 0;
           ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      require(::access(marker.c_str(), F_OK) == 0,
              "adapter lifecycle race did not reach the server");
    };

    constexpr char close_race_path[] = "\\/adapter-close-race";
    const std::string close_marker =
        root_path + "/.adapter-close-race-active";
    const int close_race_fd = wrapped_open(
        close_race_path, O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
    std::vector<std::byte> race_block(adapter_block_size, std::byte{0x5a});
    require(close_race_fd >= 1048576 &&
                wrapped_pwrite(close_race_fd, race_block.data(),
                               race_block.size(), 0) ==
                    static_cast<ssize_t>(race_block.size()),
            "close-race adapter fixture seed failed");
    (void)::unlink(close_marker.c_str());
    ssize_t close_race_write = -1;
    int close_race_write_error = 0;
    std::thread close_race_thread([&] {
      close_race_write = wrapped_pwrite(close_race_fd, race_block.data(),
                                        race_block.size(), 0);
      close_race_write_error = errno;
    });
    wait_for_marker(close_marker);
    const int close_race_result = wrapped_close(close_race_fd);
    const int close_race_close_error = errno;
    close_race_thread.join();
    require(close_race_write == static_cast<ssize_t>(race_block.size()) &&
                close_race_result == 0,
            std::string("close did not drain an in-flight positioned write: ") +
                "write=" + std::to_string(close_race_write) + " (" +
                std::strerror(close_race_write_error) + "), close=" +
                std::to_string(close_race_result) + " (" +
                std::strerror(close_race_close_error) + ")");
    require(wrapped_unlink(close_race_path) == 0,
            "close-race adapter fixture cleanup failed");
    (void)::unlink(close_marker.c_str());

    const char* skip_adapter_fork =
        std::getenv("ORCHFS_SKIP_ADAPTER_FORK_TEST");
    if (skip_adapter_fork == nullptr ||
        std::strcmp(skip_adapter_fork, "0") == 0) {
      constexpr char fork_parent_path[] = "\\/adapter-fork-parent";
      const int fork_parent_fd = wrapped_open(
          fork_parent_path, O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
      require(fork_parent_fd >= 1048576 &&
                  wrapped_pwrite(fork_parent_fd, race_block.data(),
                                 race_block.size(), 0) ==
                      static_cast<ssize_t>(race_block.size()),
              "fork adapter parent fixture setup failed");
      const pid_t adapter_child = ::fork();
      require(adapter_child >= 0, "fork adapter child failed");
      if (adapter_child == 0) {
        std::byte inherited_byte{};
        errno = 0;
        const bool inherited_rejected =
            wrapped_pread(fork_parent_fd, &inherited_byte, 1, 0) == -1 &&
            errno == EBADF;
        const int child_fd = wrapped_open(
            "\\/adapter-fork-child",
            O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
        const bool child_session_works =
            child_fd >= 1048576 &&
            wrapped_pwrite(child_fd, race_block.data(), race_block.size(), 0) ==
                static_cast<ssize_t>(race_block.size()) &&
            wrapped_close(child_fd) == 0;
        _exit(inherited_rejected && child_session_works ? 0 : 1);
      }
      int adapter_child_status = 0;
      require(::waitpid(adapter_child, &adapter_child_status, 0) ==
                      adapter_child &&
                  WIFEXITED(adapter_child_status) &&
                  WEXITSTATUS(adapter_child_status) == 0,
              "forked adapter did not establish an isolated session");
      require(wrapped_close(fork_parent_fd) == 0 &&
                  wrapped_unlink(fork_parent_path) == 0 &&
                  wrapped_unlink("\\/adapter-fork-child") == 0,
              "fork adapter fixture cleanup failed");
    }

    constexpr char reconnect_old_path[] = "\\/adapter-reconnect-old";
    const int reconnect_old_fd = wrapped_open(
        reconnect_old_path, O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
    require(reconnect_old_fd >= 1048576 &&
                wrapped_pwrite(reconnect_old_fd, "R", 1, 0) == 1,
            "adapter reconnect fixture setup failed");
    const std::string reconnect_ready =
        root_path + "/.adapter-reconnect-ready";
    const std::string reconnect_continue =
        root_path + "/.adapter-reconnect-continue";
    const int reconnect_marker = ::open(
        reconnect_ready.c_str(), O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
    require(reconnect_marker >= 0 && ::close(reconnect_marker) == 0,
            "adapter reconnect ready marker failed");
    for (int retry = 0;
         retry < 5000 && ::access(reconnect_continue.c_str(), F_OK) != 0;
         ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    require(::access(reconnect_continue.c_str(), F_OK) == 0,
            "adapter reconnect server restart timed out");

    bool old_epoch_failed = false;
    for (int retry = 0; retry < 5000 && !old_epoch_failed; ++retry) {
      char value = 0;
      errno = 0;
      old_epoch_failed = wrapped_pread(reconnect_old_fd, &value, 1, 0) == -1;
      if (!old_epoch_failed) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }
    require(old_epoch_failed,
            "adapter retained an inherited handle after its session died");

    constexpr char reconnect_new_path[] = "\\/adapter-reconnect-new";
    int reconnect_new_fd = -1;
    for (int retry = 0; retry < 5000 && reconnect_new_fd < 0; ++retry) {
      reconnect_new_fd = wrapped_open(
          reconnect_new_path, O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
      if (reconnect_new_fd < 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }
    require(reconnect_new_fd >= 1048576 &&
                wrapped_pwrite(reconnect_new_fd, "N", 1, 0) == 1,
            "adapter did not establish a replacement SessionEpoch");
    require(wrapped_close(reconnect_old_fd) == 0 &&
                wrapped_close(reconnect_new_fd) == 0 &&
                wrapped_unlink(reconnect_old_path) == 0 &&
                wrapped_unlink(reconnect_new_path) == 0,
            "adapter reconnect fixture cleanup failed");

    require(wrapped_mkdir("\\/adapter-enable-durable", 0755) == 0,
            "durable-write capability fixture creation failed");
    const int durable_fsync_fd = wrapped_open(
        "\\/adapter-durable-fsync",
        O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
    require(durable_fsync_fd >= 1048576 &&
                wrapped_pwrite(durable_fsync_fd, "D", 1, 0) == 1 &&
                wrapped_fsync(durable_fsync_fd) == 0 &&
                wrapped_close(durable_fsync_fd) == 0 &&
                wrapped_unlink("\\/adapter-durable-fsync") == 0 &&
                wrapped_rmdir("\\/adapter-enable-durable") == 0,
            "adapter did not honor the negotiated durable-write capability");

    constexpr char shutdown_race_path[] = "\\/adapter-shutdown-race";
    const std::string shutdown_marker =
        root_path + "/.adapter-shutdown-race-active";
    const int shutdown_race_fd = wrapped_open(
        shutdown_race_path, O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644);
    require(shutdown_race_fd >= 1048576 &&
                wrapped_pwrite(shutdown_race_fd, race_block.data(),
                               race_block.size(), 0) ==
                    static_cast<ssize_t>(race_block.size()),
            "shutdown-race adapter fixture seed failed");
    constexpr char directory_shutdown_race_path[] =
        "\\/adapter-directory-shutdown-race";
    require(wrapped_mkdir(directory_shutdown_race_path, 0755) == 0,
            "directory shutdown-race fixture creation failed");
    const int directory_child = wrapped_open(
        "\\/adapter-directory-shutdown-race/child",
        O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0644);
    require(directory_child >= 1048576 &&
                wrapped_close(directory_child) == 0,
            "directory shutdown-race child creation failed");
    DIR* shutdown_race_directory =
        wrapped_opendir(directory_shutdown_race_path);
    require(shutdown_race_directory != nullptr,
            "directory shutdown-race opendir failed");
    (void)::unlink(shutdown_marker.c_str());
    const std::string directory_shutdown_marker =
        root_path + "/.adapter-directory-shutdown-race-active";
    (void)::unlink(directory_shutdown_marker.c_str());
    ssize_t shutdown_race_write = -1;
    bool shutdown_race_directory_read = false;
    std::thread shutdown_race_thread([&] {
      shutdown_race_write = wrapped_pwrite(
          shutdown_race_fd, race_block.data(), race_block.size(), 0);
    });
    std::thread directory_shutdown_race_thread([&] {
      shutdown_race_directory_read =
          wrapped_readdir(shutdown_race_directory) != nullptr;
    });
    wait_for_marker(shutdown_marker);
    wait_for_marker(directory_shutdown_marker);
    adapter_shutdown();
    shutdown_race_thread.join();
    directory_shutdown_race_thread.join();
    require(shutdown_race_write == static_cast<ssize_t>(race_block.size()),
            "adapter shutdown did not drain an in-flight positioned write");
    require(shutdown_race_directory_read,
            "adapter shutdown did not drain an in-flight directory read");
    errno = 0;
    require(wrapped_pread(shutdown_race_fd, race_block.data(), 1, 0) == -1 &&
                errno == ESHUTDOWN,
            "stopped adapter accepted a new file lease");

    return 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "wrapper client failure: %s\n", error.what());
    return 1;
  }
}

int run_benchmark_client(const std::string& endpoint, std::size_t run_index) {
  try {
    for (int retry = 0; retry < 200 && ::access(endpoint.c_str(), F_OK) != 0;
         ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    require(::access(endpoint.c_str(), F_OK) == 0,
            "benchmark client timed out waiting for server");

    const std::size_t block_size = benchmark_block_size();

    orchfs::async::RuntimeOptions runtime_options;
    runtime_options.worker_count = benchmark_stream_count;
    runtime_options.cpu_set =
        benchmark_cpu_set("ORCHFS_ASYNC_BENCHMARK_CLIENT_CPUS");
    runtime_options.spin_before_park = benchmark_spin_count();
    auto created = orchfs::async::Runtime::create(std::move(runtime_options));
    require(static_cast<bool>(created), "benchmark Runtime::create failed");
    auto runtime = std::move(created).value();

    orchfs::async::ClientOptions client_options;
    client_options.endpoint = endpoint;
    client_options.ring_capacity = 64;
    client_options.data_slot_size =
        block_size + sizeof(orchfs::async::RpcRequest);
    auto client = run(
        *runtime, orchfs::async::Client::connect(*runtime, client_options));

    std::vector<orchfs::async::File> files;
    std::vector<std::vector<std::byte>> buffers;
    std::vector<std::string> paths;
    files.reserve(benchmark_stream_count);
    buffers.reserve(benchmark_stream_count);
    paths.reserve(benchmark_stream_count);
    for (std::size_t stream = 0; stream < benchmark_stream_count; ++stream) {
      paths.push_back("/async-benchmark-" + std::to_string(::getpid()) + "-" +
                      std::to_string(stream));
      files.push_back(run(
          *runtime,
          client.open(paths.back(), O_CREAT | O_RDWR | O_TRUNC, 0644)));
      buffers.emplace_back(
          block_size,
          static_cast<std::byte>(static_cast<unsigned char>(stream + 1)));
    }

    const auto warmup_write = run_benchmark_phase(
        *runtime, benchmark_stream_count, [&](std::size_t stream) {
          return benchmark_write_stream(files[stream], buffers[stream],
                                        benchmark_warmup_operations, 0);
        });
    require(warmup_write.bytes == benchmark_stream_count *
                                      benchmark_warmup_operations *
                                      block_size,
            "benchmark write warmup was incomplete");
    const auto warmup_read = run_benchmark_phase(
        *runtime, benchmark_stream_count, [&](std::size_t stream) {
          return benchmark_read_stream(files[stream], buffers[stream],
                                       benchmark_warmup_operations, 0);
        });
    require(warmup_read.bytes == warmup_write.bytes,
            "benchmark read warmup was incomplete");

    const std::uint64_t timed_offset =
        benchmark_warmup_operations * block_size;
    const std::size_t timed_operations = benchmark_timed_operations();
    const std::uint64_t timed_end =
        timed_offset + timed_operations * block_size;
    // The legacy OrchFS core does not create sparse holes with pwrite: an
    // offset beyond the current end returns a short write. Preallocate outside
    // the sample so strided coroutine lanes measure steady-state data writes
    // with identical file extents on the host mock and real KFS/SPDK paths.
    for (auto& file : files) {
      run(*runtime, file.truncate(timed_end));
    }
    const char* phase_value =
        std::getenv("ORCHFS_ASYNC_BENCHMARK_PHASE");
    const std::string_view phase =
        phase_value == nullptr ? std::string_view("both") : phase_value;
    require(phase == "write" || phase == "read" || phase == "both",
            "ORCHFS_ASYNC_BENCHMARK_PHASE must be write, read, or both");
    const bool measure_write = phase != "read";
    const bool measure_read = phase != "write";
    const std::size_t coroutine_count =
        benchmark_coroutine_count(timed_operations);
    const std::size_t coroutines_per_stream =
        coroutine_count / benchmark_stream_count;
    const std::size_t operations_per_coroutine =
        benchmark_stream_count * timed_operations / coroutine_count;
    const std::uint64_t coroutine_stride =
        coroutines_per_stream * block_size;
    std::vector<std::vector<std::byte>> read_buffers(
        coroutine_count, std::vector<std::byte>(block_size));
    std::vector<std::vector<std::chrono::nanoseconds>> write_latencies(
        coroutine_count);
    std::vector<std::vector<std::chrono::nanoseconds>> read_latencies(
        coroutine_count);
    for (std::size_t coroutine = 0; coroutine < coroutine_count;
         ++coroutine) {
      write_latencies[coroutine].reserve(operations_per_coroutine);
      read_latencies[coroutine].reserve(operations_per_coroutine);
    }

    // Allocate and populate the complete timed range outside the sample. The
    // measured write is a steady aligned overwrite in every benchmark layer,
    // so metadata allocation is not accidentally charged only to RPC E2E.
    (void)run_benchmark_phase(
        *runtime, coroutine_count, [&](std::size_t coroutine) {
          const std::size_t stream = coroutine % benchmark_stream_count;
          const std::size_t lane = coroutine / benchmark_stream_count;
          return benchmark_write_stream(files[stream], buffers[stream],
                                        operations_per_coroutine,
                                        timed_offset + lane * block_size,
                                        coroutine_stride, false);
        });
    (void)run_benchmark_phase(
        *runtime, benchmark_stream_count, [&](std::size_t stream) {
          return benchmark_write_stream(files[stream], buffers[stream], 0, 0);
        });

    BenchmarkSample write_sample;
    if (measure_write) {
      write_sample = run_benchmark_phase(
          *runtime, coroutine_count, [&](std::size_t coroutine) {
            const std::size_t stream = coroutine % benchmark_stream_count;
            const std::size_t lane = coroutine / benchmark_stream_count;
            return benchmark_write_stream(files[stream], buffers[stream],
                                          operations_per_coroutine,
                                          timed_offset + lane * block_size,
                                          coroutine_stride, false,
                                          &write_latencies[coroutine]);
          });
      const auto sync_sample = run_benchmark_phase(
          *runtime, benchmark_stream_count, [&](std::size_t stream) {
            return benchmark_write_stream(files[stream], buffers[stream], 0,
                                          0);
          });
      write_sample.elapsed += sync_sample.elapsed;
    }

    BenchmarkSample read_sample;
    if (measure_read) {
      read_sample = run_benchmark_phase(
          *runtime, coroutine_count, [&](std::size_t coroutine) {
            const std::size_t stream = coroutine % benchmark_stream_count;
            const std::size_t lane = coroutine / benchmark_stream_count;
            return benchmark_read_stream(
                files[stream], read_buffers[coroutine],
                operations_per_coroutine, timed_offset + lane * block_size,
                coroutine_stride, &read_latencies[coroutine]);
          });
    }

    const std::uint64_t expected_bytes =
        benchmark_stream_count * timed_operations * block_size;
    if (measure_write) {
      require(write_sample.bytes == expected_bytes,
              "benchmark write phase was incomplete");
      print_benchmark_sample("write+sync", write_sample, coroutine_count,
                             timed_operations, run_index, write_latencies);
    }
    if (measure_read) {
      require(read_sample.bytes == expected_bytes,
              "benchmark read phase was incomplete");
      for (std::size_t coroutine = 0; coroutine < coroutine_count;
           ++coroutine) {
        const std::size_t stream = coroutine % benchmark_stream_count;
        const auto expected =
            static_cast<std::byte>(static_cast<unsigned char>(stream + 1));
        require(std::all_of(read_buffers[coroutine].begin(),
                            read_buffers[coroutine].end(),
                            [expected](std::byte value) {
                              return value == expected;
                            }),
                "benchmark read data mismatch");
      }
      print_benchmark_sample("read", read_sample, coroutine_count,
                             timed_operations, run_index, read_latencies);
    }

    for (std::size_t stream = 0; stream < benchmark_stream_count; ++stream) {
      run(*runtime, files[stream].close());
      run(*runtime, client.unlink(paths[stream]));
    }
    run(*runtime, client.shutdown());
    runtime->request_stop();
    require(static_cast<bool>(runtime->join()),
            "benchmark Runtime::join failed");
    return 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "benchmark client failure: %s\n", error.what());
    return 1;
  }
}

struct PreferredLaneFixture {
  std::string path;
  std::uint64_t inode{};
};

PreferredLaneFixture make_preferred_lane_fixture(
    orchfs::async::Runtime& server_runtime, std::string_view prefix,
    std::size_t required_owner) {
  for (std::size_t attempt = 0; attempt < 256; ++attempt) {
    const std::string path = "/" + std::string(prefix) + "-" +
                             std::to_string(attempt);
    const std::string local_path = root_path + path;
    const int fd = ::open(local_path.c_str(),
                          O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0644);
    require(fd >= 0, "preferred-lane fixture creation failed");
    struct stat value {};
    require(::fstat(fd, &value) == 0 && ::close(fd) == 0,
            "preferred-lane fixture stat failed");
    const auto inode = static_cast<std::uint64_t>(value.st_ino);
    if (server_runtime.owner_for(inode) == required_owner) {
      return {.path = path, .inode = inode};
    }
    require(::unlink(local_path.c_str()) == 0,
            "preferred-lane fixture retry cleanup failed");
  }
  throw std::runtime_error(
      "could not create a fixture on the requested server owner class");
}

int run_preferred_lane_client(const std::string& endpoint,
                              const std::string& path,
                              std::string_view mode) {
  try {
    require(mode == "aligned" || mode == "direct" || mode == "fallback",
            "invalid preferred-lane client mode");
    for (int retry = 0; retry < 200 && ::access(endpoint.c_str(), F_OK) != 0;
         ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    require(::access(endpoint.c_str(), F_OK) == 0,
            "preferred-lane client timed out waiting for server");

    orchfs::async::RuntimeOptions runtime_options;
    runtime_options.worker_count = mode == "fallback" ? 1 : 2;
    auto created = orchfs::async::Runtime::create(std::move(runtime_options));
    require(static_cast<bool>(created),
            "preferred-lane client Runtime::create failed");
    auto runtime = std::move(created).value();
    orchfs::async::ClientOptions options;
    options.endpoint = endpoint;
    options.lane_count = mode == "fallback" ? 1 : 3;
    options.ring_capacity = 8;
    options.data_slot_size = 4096;
    auto client = run(
        *runtime, orchfs::async::Client::connect(*runtime, options));
    auto original = run(*runtime, client.open(path, O_RDWR | O_TRUNC));
    orchfs::async::File file = std::move(original);

    if (mode == "aligned") {
      const std::array<std::byte, 4> value{
          std::byte{'l'}, std::byte{'a'}, std::byte{'n'}, std::byte{'e'}};
      require(run(*runtime, file.write(value)) == value.size() &&
                  run(*runtime, file.seek(0, SEEK_SET)) == 0,
              "aligned implicit I/O setup failed");
      std::array<std::byte, value.size()> readback{};
      require(run(*runtime, file.read(readback)) == readback.size() &&
                  readback == value &&
                  run(*runtime, file.stat()).size == value.size(),
              "aligned implicit I/O readback failed");
      run(*runtime, file.truncate(2048));
    } else if (mode == "direct") {
      run(*runtime, file.truncate(2048));
      const std::string marker =
          (std::filesystem::path(endpoint).parent_path() /
           ".preferred-lane-direct-active")
              .string();
      std::array<std::byte, 1024> first_block{std::byte{0x31}};
      std::array<std::byte, 1024> second_block{std::byte{0x52}};
      std::size_t first_bytes = 0;
      std::size_t second_bytes = 0;
      std::error_code first_error;
      std::error_code second_error;
      std::thread first([&] {
        auto written = file.write_at_blocking(0, first_block);
        if (written) {
          first_bytes = written.value();
        } else {
          first_error = written.error();
        }
      });
      for (int retry = 0;
           retry < 5000 && ::access(marker.c_str(), F_OK) != 0; ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      const bool marker_ready = ::access(marker.c_str(), F_OK) == 0;
      if (!marker_ready) {
        first.join();
        require(false,
                "preferred-lane direct call did not hold its transport gate");
      }
      std::thread second([&] {
        auto written = file.write_at_blocking(1024, second_block);
        if (written) {
          second_bytes = written.value();
        } else {
          second_error = written.error();
        }
      });
      first.join();
      second.join();
      require(!first_error && !second_error &&
                  first_bytes == first_block.size() &&
                  second_bytes == second_block.size(),
              "concurrent preferred-lane direct writes failed");
      std::array<std::byte, 1024> first_readback{};
      std::array<std::byte, 1024> second_readback{};
      require(run(*runtime, file.read_at(0, first_readback)) ==
                      first_readback.size() &&
                  run(*runtime, file.read_at(1024, second_readback)) ==
                      second_readback.size() &&
                  first_readback == first_block &&
                  second_readback == second_block,
              "concurrent preferred-lane direct write readback failed");
    } else {
      const std::array<std::byte, 1> value{std::byte{0x7a}};
      require(run(*runtime, file.write_at(0, value)) == value.size(),
              "underprovisioned File fallback write failed");
    }

    run(*runtime, file.close());
    run(*runtime, client.shutdown());
    runtime->request_stop();
    require(static_cast<bool>(runtime->join()),
            "preferred-lane client Runtime::join failed");
    return 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "preferred-lane client failure: %s\n", error.what());
    return 1;
  }
}

void exercise_preferred_lane_routing(
    const std::string& endpoint, orchfs::async::Server& server,
    orchfs::async::Runtime& server_runtime) {
  const auto aligned_fixture = make_preferred_lane_fixture(
      server_runtime, "preferred-lane-aligned", 0);
  const auto direct_fixture = make_preferred_lane_fixture(
      server_runtime, "preferred-lane-direct", 2);

  {
    auto transport = connect_raw(
        endpoint,
        {.lane_count = 4, .ring_capacity = 8, .data_slot_size = 4096});
    orchfs::async::RpcRequest request;
    request.open_flags = O_RDWR;
    const auto reply = raw_rpc(
        transport, orchfs::async::Opcode::open,
        make_raw_request(request, aligned_fixture.path));
    require(reply.descriptor.status == 0 &&
                orchfs::async::has_flag(
                    reply.descriptor.flags,
                    orchfs::async::DescriptorFlag::has_preferred_lane) &&
                reply.descriptor.preferred_lane < 4 &&
                reply.descriptor.preferred_lane %
                        server_runtime.worker_count() ==
                    server_runtime.owner_for(aligned_fixture.inode),
            "full-coverage open did not advertise an owner-aligned lane");
    raw_close(transport, reply.descriptor.result_length);
  }

  {
    auto transport = connect_raw(
        endpoint,
        {.lane_count = 3, .ring_capacity = 8, .data_slot_size = 4096});
    orchfs::async::RpcRequest request;
    request.open_flags = O_RDWR;
    const auto reply = raw_rpc(
        transport, orchfs::async::Opcode::open,
        make_raw_request(request, direct_fixture.path));
    require(reply.descriptor.status == 0 &&
                orchfs::async::has_flag(
                    reply.descriptor.flags,
                    orchfs::async::DescriptorFlag::has_preferred_lane) &&
                reply.descriptor.preferred_lane == 2,
            "nonzero inode owner did not advertise its exact lane");
    raw_close(transport, reply.descriptor.result_length);
  }

  {
    auto transport = connect_raw(
        endpoint,
        {.lane_count = 1, .ring_capacity = 8, .data_slot_size = 4096});
    orchfs::async::RpcRequest request;
    request.open_flags = O_RDWR;
    const auto reply = raw_rpc(
        transport, orchfs::async::Opcode::open,
        make_raw_request(request, direct_fixture.path));
    require(reply.descriptor.status == 0 &&
                !orchfs::async::has_flag(
                    reply.descriptor.flags,
                    orchfs::async::DescriptorFlag::has_preferred_lane) &&
                reply.descriptor.preferred_lane ==
                    orchfs::async::kInvalidIpcLane,
            "underprovisioned open remapped an unavailable inode owner");
    raw_close(transport, reply.descriptor.result_length);
  }

  {
    auto transport = connect_raw(
        endpoint,
        {.lane_count = 1, .ring_capacity = 8, .data_slot_size = 4096});
    orchfs::async::RpcRequest request;
    orchfs::async::IpcDescriptor descriptor;
    descriptor.opcode = orchfs::async::Opcode::ping;
    descriptor.flags = orchfs::async::DescriptorFlag::request |
                       orchfs::async::DescriptorFlag::has_preferred_lane;
    descriptor.preferred_lane = 0;
    const auto error = transport.try_submit(
        0, descriptor, make_raw_request(request));
    require(!error, "malformed preferred-lane request submission failed");
    const auto reply = raw_receive_eventually(transport, 0);
    require(reply.descriptor.status == -EPROTO &&
                !orchfs::async::has_flag(
                    reply.descriptor.flags,
                    orchfs::async::DescriptorFlag::has_preferred_lane) &&
                reply.descriptor.preferred_lane ==
                    orchfs::async::kInvalidIpcLane,
            "server accepted or echoed a request-side preferred lane");
  }

  const std::string direct_marker =
      root_path + "/.preferred-lane-direct-active";
  const std::string direct_release =
      root_path + "/.preferred-lane-direct-release";
  const auto run_client_mode = [&](std::string_view mode,
                                   const std::string& path,
                                   std::size_t expected_handoffs) {
    const auto before = server.session_stats().owner_handoffs;
    const std::string mode_text(mode);
    const pid_t child = ::fork();
    require(child >= 0, "fork preferred-lane client failed");
    if (child == 0) {
      ::execl("/proc/self/exe", "async_client_server_test",
              "--preferred-lane-client", endpoint.c_str(), path.c_str(),
              mode_text.c_str(), static_cast<char*>(nullptr));
      std::perror("exec preferred-lane client");
      _exit(127);
    }
    bool direct_active_observed = true;
    if (mode == "direct") {
      // The server delay hook publishes the active marker while it holds the
      // first direct request. Its transport gate is already released by then,
      // so the concurrent second direct call shares the same preferred lane
      // instead of serializing behind the round trip and falling back.
      direct_active_observed = false;
      for (int retry = 0; retry < 5000; ++retry) {
        if (::access(direct_marker.c_str(), F_OK) == 0) {
          direct_active_observed = true;
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      // Let the second concurrent direct call reach the shared preferred lane
      // before releasing the server.
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      const int release = ::open(direct_release.c_str(),
                                 O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
      require(release >= 0 && ::close(release) == 0,
              "preferred-lane direct release marker failed");
    }
    int status = 0;
    require(::waitpid(child, &status, 0) == child,
            "waitpid preferred-lane client failed");
    require(WIFEXITED(status) && WEXITSTATUS(status) == 0,
            "preferred-lane client process failed");
    require(direct_active_observed,
            "preferred-lane direct call did not reach the server while its "
            "transport gate was released");
    require(server.session_stats().owner_handoffs ==
                before + expected_handoffs,
            std::string(mode) +
                " preferred-lane client observed unexpected owner handoffs");
  };

  run_client_mode("aligned", aligned_fixture.path, 0);
  delayed_preferred_lane_direct_once.store(false,
                                            std::memory_order_release);
  (void)::unlink(direct_marker.c_str());
  (void)::unlink(direct_release.c_str());
  run_client_mode("direct", direct_fixture.path, 0);
  run_client_mode("fallback", direct_fixture.path, 1);
  require(::unlink((root_path + aligned_fixture.path).c_str()) == 0 &&
              ::unlink((root_path + direct_fixture.path).c_str()) == 0,
          "preferred-lane fixture cleanup failed");
  (void)::unlink(direct_marker.c_str());
  (void)::unlink(direct_release.c_str());
}

int run_client(const std::string& endpoint) {
  try {
    for (int retry = 0; retry < 200 && ::access(endpoint.c_str(), F_OK) != 0;
         ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    exercise_raw_openat_and_disconnect(endpoint);

    orchfs::async::RuntimeOptions runtime_options;
    runtime_options.worker_count = 2;
    auto created = orchfs::async::Runtime::create(std::move(runtime_options));
    require(static_cast<bool>(created), "client Runtime::create failed");
    auto runtime = std::move(created).value();

    orchfs::async::ClientOptions client_options;
    client_options.endpoint = endpoint;
    client_options.ring_capacity = 8;
    client_options.data_slot_size = 4096;
    auto client = run(*runtime,
                      orchfs::async::Client::connect(*runtime, client_options));

    std::string oversized_path(client_options.data_slot_size, 'x');
    oversized_path.front() = '/';
    require(run_error(*runtime,
                      client.open(std::move(oversized_path), O_RDONLY)) ==
                std::make_error_code(std::errc::message_size),
            "oversized request did not return message_size");

    auto file = run(*runtime, client.open("/alpha", O_CREAT | O_RDWR, 0644));
    const std::array<std::byte, 11> message{
        std::byte{'h'}, std::byte{'e'}, std::byte{'l'}, std::byte{'l'},
        std::byte{'o'}, std::byte{' '}, std::byte{'o'}, std::byte{'r'},
        std::byte{'c'}, std::byte{'h'}, std::byte{'!'},
    };
    require(run(*runtime, file.write(message)) == message.size(),
            "short async write");
    require(run(*runtime, file.seek(0, SEEK_SET)) == 0, "seek failed");

    std::array<std::byte, message.size()> read_buffer{};
    require(run(*runtime, file.read(read_buffer)) == read_buffer.size(),
            "short async read");
    require(read_buffer == message, "read data mismatch");

    const std::array<std::byte, 5> patch{
        std::byte{'C'}, std::byte{'+'}, std::byte{'+'}, std::byte{'2'},
        std::byte{'0'},
    };
    require(run(*runtime, file.write_at(6, patch)) == patch.size(),
            "short positioned write");
    std::array<std::byte, patch.size()> patch_read{};
    require(run(*runtime, file.read_at(6, patch_read)) == patch_read.size(),
            "short positioned read");
    require(patch_read == patch, "positioned data mismatch");

    run(*runtime, file.truncate(0));
    require(run(*runtime, file.seek(0, SEEK_SET)) == 0,
            "seek before serialized writes failed");
    std::vector<std::byte> first_write(9000, std::byte{'A'});
    std::vector<std::byte> second_write(9000, std::byte{'B'});
    auto first_submitted = runtime->submit(file.write(first_write));
    auto second_submitted = runtime->submit(file.write(second_write));
    require(first_submitted && second_submitted,
            "concurrent implicit write submit failed");
    auto first_joined = std::move(first_submitted).value().join();
    auto second_joined = std::move(second_submitted).value().join();
    require(first_joined && second_joined,
            "concurrent implicit write join failed");
    auto first_result = std::move(first_joined).value();
    auto second_result = std::move(second_joined).value();
    require(first_result && first_result.value() == first_write.size() &&
                second_result && second_result.value() == second_write.size(),
            "concurrent implicit write failed");
    std::vector<std::byte> serialized(first_write.size() + second_write.size());
    require(run(*runtime, file.read_at(0, serialized)) == serialized.size(),
            "serialized write readback failed");
    const bool first_then_second =
        std::all_of(serialized.begin(),
                    serialized.begin() + static_cast<std::ptrdiff_t>(first_write.size()),
                    [](std::byte value) { return value == std::byte{'A'}; }) &&
        std::all_of(serialized.begin() +
                        static_cast<std::ptrdiff_t>(first_write.size()),
                    serialized.end(),
                    [](std::byte value) { return value == std::byte{'B'}; });
    const bool second_then_first =
        std::all_of(serialized.begin(),
                    serialized.begin() + static_cast<std::ptrdiff_t>(second_write.size()),
                    [](std::byte value) { return value == std::byte{'B'}; }) &&
        std::all_of(serialized.begin() +
                        static_cast<std::ptrdiff_t>(second_write.size()),
                    serialized.end(),
                    [](std::byte value) { return value == std::byte{'A'}; });
    require(first_then_second || second_then_first,
            "multi-chunk implicit writes interleaved");

    const auto file_stat = run(*runtime, file.stat());
    require(file_stat.size == static_cast<std::int64_t>(serialized.size()),
            "bad file size");
    constexpr std::int64_t large_offset = 3LL * 1024 * 1024 * 1024;
    require(run(*runtime, file.seek(large_offset, SEEK_SET)) ==
                static_cast<std::uint64_t>(large_offset),
            "64-bit seek was truncated by the RPC/legacy boundary");
    require(run(*runtime, file.seek(0, SEEK_CUR)) ==
                static_cast<std::uint64_t>(large_offset),
            "64-bit SEEK_CUR position mismatch");
    require(run(*runtime, file.seek(0, SEEK_END)) == serialized.size(),
            "SEEK_END(0) did not select the file size");
    run(*runtime, file.sync());
    run(*runtime, file.close());

    auto relative_file =
        run(*runtime, client.open("relative-old", O_CREAT | O_RDWR, 0644));
    require(run(*runtime, relative_file.write(message)) == message.size(),
            "relative rename fixture write failed");
    run(*runtime, relative_file.close());
    constexpr std::size_t legacy_name_max = 230;
    const std::string maximum_name(legacy_name_max, 'm');
    const std::string oversized_name(legacy_name_max + 1, 'x');
    run(*runtime, client.rename("relative-old", maximum_name));
    require(run_error(*runtime,
                      client.rename(maximum_name, oversized_name)) ==
                std::errc::filename_too_long,
            "oversized rename basename reached the legacy core");
    run(*runtime, client.rename(maximum_name, "relative-new"));
    require(run(*runtime, client.stat("relative-new")).size ==
                static_cast<std::int64_t>(message.size()),
            "bare relative rename did not preserve the file");
    require(run_error(*runtime, client.stat("relative-old")) ==
                std::errc::no_such_file_or_directory,
            "bare relative rename left the old name visible");
    run(*runtime, client.unlink("relative-new"));

    run(*runtime, client.rename("/alpha", "/renamed"));
    auto deferred_stat = client.stat(std::string("/renamed"));
    require(run(*runtime, std::move(deferred_stat)).size ==
                static_cast<std::int64_t>(serialized.size()),
            "path copy/stat failed");

#ifdef O_DIRECTORY
    require(run_error(
                *runtime,
                client.open("/renamed", O_RDONLY | O_DIRECTORY)) ==
                std::errc::not_a_directory,
            "O_DIRECTORY accepted a regular file");
    require(run_error(
                *runtime,
                client.open("/directory-create-side-effect",
                            O_RDONLY | O_CREAT | O_DIRECTORY, 0755)) ==
                std::errc::invalid_argument,
            "O_CREAT|O_DIRECTORY was not rejected");
    require(run_error(*runtime,
                      client.stat("/directory-create-side-effect")) ==
                std::errc::no_such_file_or_directory,
            "failed O_CREAT|O_DIRECTORY left a regular file behind");
#endif

    run(*runtime,
        client.make_directory("/client-direct-async-multiplex", 0755));
    auto multiplex_child = run(
        *runtime,
        client.open("/client-direct-async-multiplex/child",
                    O_CREAT | O_RDWR, 0644));
    run(*runtime, multiplex_child.close());
    auto multiplex_file = run(
        *runtime,
        client.open("/client-direct-async-multiplex-file",
                    O_CREAT | O_RDWR, 0644));
    auto multiplex_directory = run(
        *runtime,
        client.open_directory("/client-direct-async-multiplex"));
    std::array<orchfs::async::DirEntry, 32> multiplex_entries;
    const std::string multiplex_marker =
        root_path + "/.client-direct-async-multiplex-active";
    (void)::unlink(multiplex_marker.c_str());
    auto multiplex_submitted = runtime->submit(
        multiplex_directory.next_batch(multiplex_entries));
    require(static_cast<bool>(multiplex_submitted),
            "direct/async multiplex directory submit failed");
    for (int retry = 0;
         retry < 500 && ::access(multiplex_marker.c_str(), F_OK) != 0;
         ++retry) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    require(::access(multiplex_marker.c_str(), F_OK) == 0,
            "direct/async multiplex read did not reach the server");
    const std::array<std::byte, 1> multiplex_byte{std::byte{'M'}};
    std::size_t multiplex_written = 0;
    std::error_code multiplex_write_error;
    std::thread multiplex_writer([&] {
      auto written = multiplex_file.write_at_blocking(0, multiplex_byte);
      if (written) {
        multiplex_written = written.value();
      } else {
        multiplex_write_error = written.error();
      }
    });
    multiplex_writer.join();
    auto multiplex_joined =
        std::move(multiplex_submitted).value().join();
    require(static_cast<bool>(multiplex_joined),
            "direct/async multiplex directory join failed");
    auto multiplex_read = std::move(multiplex_joined).value();
    require(multiplex_read && multiplex_read.value() == 1 &&
                multiplex_entries[0].name == "child" &&
                !multiplex_write_error && multiplex_written == 1,
            "direct caller did not multiplex an earlier async completion");
    run(*runtime, multiplex_directory.close());
    run(*runtime, multiplex_file.close());
    run(*runtime, client.unlink("/client-direct-async-multiplex/child"));
    run(*runtime,
        client.unlink("/client-direct-async-multiplex-file"));
    run(*runtime,
        client.remove_directory("/client-direct-async-multiplex"));

    run(*runtime, client.make_directory("/directory", 0755));
    auto directory = run(*runtime, client.open_directory("/"));
    std::array<orchfs::async::DirEntry, 32> entries;
    const auto count = run(*runtime, directory.next_batch(entries));
    bool saw_renamed = false;
    bool saw_directory = false;
    for (std::size_t index = 0; index < count; ++index) {
      saw_renamed |= entries[index].name == "renamed";
      saw_directory |= entries[index].name == "directory";
    }
    require(saw_renamed && saw_directory, "directory batch missed entries");
    run(*runtime, directory.close());

    const std::string seam_name(
        orchfs::async::kDirectoryRecordNameCapacity, 'q');
    const std::string seam_path = "/" + seam_name;
    auto seam_file = run(
        *runtime, client.open(seam_path, O_CREAT | O_RDWR, 0644));
    run(*runtime, seam_file.close());
    auto seam_directory = run(*runtime, client.open_directory("/"));
    bool saw_full_capacity_name = false;
    for (;;) {
      const auto seam_count = run(
          *runtime, seam_directory.next_batch(entries));
      if (seam_count == 0) {
        break;
      }
      for (std::size_t index = 0; index < seam_count; ++index) {
        saw_full_capacity_name |= entries[index].name == seam_name;
      }
    }
    require(saw_full_capacity_name,
            "232-byte directory name failed the server/client seam");
    run(*runtime, seam_directory.close());
    run(*runtime, client.unlink(seam_path));

    run(*runtime, client.make_directory("/directory-anchor", 0755));
    auto directory_file = run(
        *runtime,
        client.open("/directory-anchor", O_RDONLY | O_DIRECTORY));
    run(*runtime,
        client.rename("/directory-anchor", "/directory-anchor-moved"));
    run(*runtime, client.make_directory("/directory-anchor", 0755));
    auto anchored_directory =
        run(*runtime, client.open_directory(directory_file));
    auto anchored_child = run(
        *runtime,
        client.open_at(anchored_directory, "child", O_CREAT | O_RDWR, 0644));
    run(*runtime, anchored_child.close());
    require(run(*runtime, client.stat("/directory-anchor-moved/child")).size ==
                0,
            "directory handle did not follow the already-open inode");
    require(run_error(*runtime, client.stat("/directory-anchor/child")) ==
                std::errc::no_such_file_or_directory,
            "directory handle was re-resolved through the recreated path");
    run(*runtime, anchored_directory.close());
    run(*runtime, directory_file.close());
    run(*runtime, client.unlink("/directory-anchor-moved/child"));
    run(*runtime, client.remove_directory("/directory-anchor-moved"));
    run(*runtime, client.remove_directory("/directory-anchor"));

    run(*runtime, client.unlink("/renamed"));
    run(*runtime, client.remove_directory("/directory"));

    auto close_retry =
        run(*runtime, client.open("/close-retry", O_CREAT | O_RDWR, 0644));
    auto close_error = run_error(*runtime, close_retry.close());
    require(close_error == std::errc::io_error,
            "injected close failure was not returned");
    require(run(*runtime, close_retry.stat()).size == 0,
            "failed close made the remote handle unusable");
    run(*runtime, close_retry.close());

    auto over_write =
        run(*runtime, client.open("/over-write", O_CREAT | O_RDWR, 0644));
    const std::array<std::byte, 1> one_byte{std::byte{'W'}};
    require(run_error(*runtime, over_write.write(one_byte)) ==
                std::errc::io_error,
            "write over-return escaped server validation");
    run(*runtime, over_write.close());

    auto over_read =
        run(*runtime, client.open("/over-read", O_CREAT | O_RDWR, 0644));
    require(run(*runtime, over_read.write(one_byte)) == one_byte.size(),
            "over-read fixture write failed");
    require(run(*runtime, over_read.seek(0, SEEK_SET)) == 0,
            "over-read fixture seek failed");
    std::array<std::byte, 1> over_read_buffer{};
    require(run_error(*runtime, over_read.read(over_read_buffer)) ==
                std::errc::io_error,
            "read over-return escaped server validation");
    run(*runtime, over_read.close());

    auto truncate_file =
        run(*runtime, client.open("/truncate-file", O_CREAT | O_RDWR, 0644));
    require(run(*runtime, truncate_file.write(message)) == message.size(),
            "truncate fixture write failed");
    run(*runtime, truncate_file.truncate(7));
    require(run(*runtime, truncate_file.stat()).size == 7,
            "handle truncate failed");
    run(*runtime, truncate_file.close());
    run(*runtime, client.truncate("/truncate-file", 3));
    require(run(*runtime, client.stat("/truncate-file")).size == 3,
            "path truncate failed");
    auto truncate_open = run(
        *runtime,
        client.open("/truncate-file", O_RDWR | O_TRUNC, 0644));
    require(run(*runtime, truncate_open.stat()).size == 0,
            "O_TRUNC was not applied under the inode gate");
    run(*runtime, truncate_open.close());

    require(run_error(*runtime,
                      client.open("/bad-access-mode", O_ACCMODE, 0644)) ==
                std::errc::invalid_argument,
            "access mode 3 was accepted");
    auto synchronous_file = run(
        *runtime,
        client.open("/synchronous-write", O_CREAT | O_RDWR | O_TRUNC | O_SYNC,
                    0644));
    require(run(*runtime, synchronous_file.write(message)) == message.size(),
            "O_SYNC write failed");
    require((run(*runtime, synchronous_file.get_flags()) & O_SYNC) == O_SYNC,
            "F_GETFL lost O_SYNC");
    run(*runtime, synchronous_file.close());
    auto failed_synchronous_file = run(
        *runtime,
        client.open("/synchronous-write-failure",
                    O_CREAT | O_RDWR | O_TRUNC | O_SYNC, 0644));
    require(run_error(*runtime, failed_synchronous_file.write(message)) ==
                std::errc::io_error,
            "O_SYNC write did not propagate its durability fence error");
    run(*runtime, failed_synchronous_file.close());
#ifdef O_DSYNC
    auto data_synchronous_file = run(
        *runtime,
        client.open("/data-synchronous-write",
                    O_CREAT | O_RDWR | O_TRUNC | O_DSYNC, 0644));
    require(run(*runtime, data_synchronous_file.write_at(0, message)) ==
                message.size(),
            "O_DSYNC positioned write failed");
    require((run(*runtime, data_synchronous_file.get_flags()) & O_DSYNC) ==
                O_DSYNC,
            "F_GETFL lost O_DSYNC");
    run(*runtime, data_synchronous_file.close());
#endif
    require(run_error(*runtime,
                      client.open("/unknown-open-flag",
                                  O_RDWR | static_cast<int>(0x40000000U),
                                  0644))
                    .value() == EOPNOTSUPP,
            "unknown open flag was accepted");
#ifdef O_PATH
    require(run_error(*runtime,
                      client.open("/unsupported-path", O_PATH, 0644))
                    .value() == EOPNOTSUPP,
            "O_PATH was accepted");
#endif
#ifdef O_TMPFILE
    require(run_error(*runtime,
                      client.open("/", O_TMPFILE | O_RDWR, 0644))
                    .value() == EOPNOTSUPP,
            "O_TMPFILE was accepted");
#endif

    auto append_seed = run(
        *runtime, client.open("/append-file", O_CREAT | O_RDWR | O_TRUNC, 0644));
    const std::array<std::byte, 1> seed{std::byte{'A'}};
    require(run(*runtime, append_seed.write(seed)) == seed.size(),
            "append seed write failed");
    run(*runtime, append_seed.close());
    auto append_left =
        run(*runtime, client.open("/append-file",
                                  O_WRONLY | O_APPEND | O_CLOEXEC));
    auto append_right =
        run(*runtime, client.open("/append-file", O_WRONLY | O_APPEND));
    const int initial_flags = run(*runtime, append_left.get_flags());
    require((initial_flags & O_ACCMODE) == O_WRONLY &&
                (initial_flags & O_APPEND) != 0 &&
                (initial_flags & O_CLOEXEC) == 0,
            "F_GETFL lost status flags or exposed O_CLOEXEC");
    int requested_status = O_APPEND | O_NONBLOCK;
    int unsupported_status = 0;
#ifdef O_DIRECT
    requested_status |= O_DIRECT;
    unsupported_status |= O_DIRECT;
#endif
#ifdef O_ASYNC
    requested_status |= O_ASYNC;
    unsupported_status |= O_ASYNC;
#endif
#ifdef O_NOATIME
    requested_status |= O_NOATIME;
    unsupported_status |= O_NOATIME;
#endif
    run(*runtime, append_left.set_flags(requested_status));
    const int updated_flags = run(*runtime, append_left.get_flags());
    require((updated_flags & O_ACCMODE) == O_WRONLY &&
                (updated_flags & (O_APPEND | O_NONBLOCK)) ==
                    (O_APPEND | O_NONBLOCK) &&
                (updated_flags & unsupported_status) == 0,
            "F_SETFL exposed an unimplemented mutable status flag");
    const std::array<std::byte, 1> left_byte{std::byte{'L'}};
    const std::array<std::byte, 1> right_byte{std::byte{'R'}};
    auto left_write = runtime->submit(append_left.write(left_byte));
    auto right_write = runtime->submit(append_right.write(right_byte));
    require(left_write && right_write, "append submit failed");
    auto left_joined = std::move(left_write).value().join();
    auto right_joined = std::move(right_write).value().join();
    require(left_joined && right_joined && left_joined.value() &&
                right_joined.value() && left_joined.value().value() == 1 &&
                right_joined.value().value() == 1,
            "atomic append writes failed");
    run(*runtime, append_left.close());
    run(*runtime, append_right.close());
    auto append_reader =
        run(*runtime, client.open("/append-file", O_RDONLY));
    std::array<std::byte, 3> append_contents{};
    require(run(*runtime, append_reader.read(append_contents)) ==
                append_contents.size(),
            "append readback length mismatch");
    require(append_contents[0] == std::byte{'A'} &&
                ((append_contents[1] == std::byte{'L'} &&
                  append_contents[2] == std::byte{'R'}) ||
                 (append_contents[1] == std::byte{'R'} &&
                  append_contents[2] == std::byte{'L'})),
            "O_APPEND overwrote data or was not atomic");
    run(*runtime, append_reader.close());

    require(run_error(*runtime, client.stat("/missing-stat")) ==
                std::errc::no_such_file_or_directory,
            "missing stat did not return ENOENT");
    require(run_error(*runtime, client.open_directory("/missing-directory")) ==
                std::errc::no_such_file_or_directory,
            "missing opendir did not return ENOENT");

    const std::size_t baseline_client_pollers =
        runtime->poller_stats().active_pollers;
    for (std::size_t iteration = 0; iteration < session_churn_count();
         ++iteration) {
      orchfs::async::Client churn_client;
      try {
        churn_client = run(
            *runtime,
            orchfs::async::Client::connect(*runtime, client_options));
      } catch (const std::exception& error) {
        throw std::runtime_error(
            "session churn connect iteration " + std::to_string(iteration) +
            " failed: " + error.what());
      }
      try {
        run(*runtime, churn_client.shutdown());
      } catch (const std::exception& error) {
        throw std::runtime_error(
            "session churn shutdown iteration " +
            std::to_string(iteration) + " failed: " + error.what());
      }
    }
    orchfs::async::RuntimePollerStats client_poller_stats;
    for (int retry = 0; retry < 1000; ++retry) {
      client_poller_stats = runtime->poller_stats();
      if (client_poller_stats.generations <= runtime->worker_count() &&
          client_poller_stats.active_pollers == baseline_client_pollers) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    require(client_poller_stats.generations <= runtime->worker_count(),
            "client Runtime retained historical poller generations");
    require(client_poller_stats.active_pollers == baseline_client_pollers,
            "client session churn leaked active pollers: active=" +
                std::to_string(client_poller_stats.active_pollers) +
                " generations=" +
                std::to_string(client_poller_stats.generations));

    auto cleanup_on_shutdown = run(
        *runtime, client.open("/cleanup-on-shutdown", O_CREAT | O_RDWR, 0644));
    run(*runtime, client.shutdown());
    (void)cleanup_on_shutdown;
    runtime->request_stop();
    require(static_cast<bool>(runtime->join()), "client Runtime::join failed");
    return 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "client failure: %s\n", error.what());
    return 1;
  }
}

}  // namespace

extern "C" {

int orchfs_open(const char* pathname, int flags, ...) {
  record_legacy_call();
  mode_t mode = 0;
  if ((flags & O_CREAT) != 0) {
    va_list arguments;
    va_start(arguments, flags);
    mode = static_cast<mode_t>(va_arg(arguments, int));
    va_end(arguments);
  }
  const int fd = ::open(host_path(pathname).c_str(), legacy_open_flags(flags),
                        mode);
  remember_file_handle(fd, pathname == nullptr ? "" : pathname);
  return fd;
}

int orchfs_openat(int dir_handle, const char* pathname, int flags, ...) {
  record_legacy_call();
  mode_t mode = 0;
  if ((flags & O_CREAT) != 0) {
    va_list arguments;
    va_start(arguments, flags);
    mode = static_cast<mode_t>(va_arg(arguments, int));
    va_end(arguments);
  }
  const int fd =
      ::openat(dir_handle, pathname, legacy_open_flags(flags), mode);
  remember_file_handle(fd, pathname == nullptr ? "" : pathname);
  return fd;
}

int orchfs_close(int fd) {
  record_legacy_call();
  if (fail_this_close_once(fd)) {
    errno = EIO;
    return -1;
  }
  const int result = ::close(fd);
  if (result == 0) {
    forget_file_handle(fd);
  }
  return result;
}
int64_t orchfs_pwrite(int fd, const void* buffer, int64_t length,
                      int64_t offset) {
  record_host_io_call();
  const auto result = ::pwrite(fd, buffer, static_cast<std::size_t>(length),
                               offset);
  return result >= 0 && file_path_is(fd, "/over-write") ? length + 1 : result;
}
int64_t orchfs_pread(int fd, void* buffer, int64_t length, int64_t offset) {
  record_host_io_call();
  const auto result = ::pread(fd, buffer, static_cast<std::size_t>(length),
                              offset);
  return result >= 0 && file_path_is(fd, "/over-read") ? length + 1 : result;
}
int orchfs_mkdir(const char* pathname, uint16_t mode) {
  record_legacy_call();
  return ::mkdir(host_path(pathname).c_str(), mode);
}
int orchfs_rmdir(const char* pathname) {
  record_legacy_call();
  return ::rmdir(host_path(pathname).c_str());
}
int orchfs_unlink(const char* pathname) {
  record_legacy_call();
  return ::unlink(host_path(pathname).c_str());
}
int orchfs_fstatfs(int fd, struct statfs* value) {
  record_legacy_call();
  return ::fstatfs(fd, value);
}
int orchfs_stat(const char* pathname, struct stat* value) {
  record_legacy_call();
  return ::stat(host_path(pathname).c_str(), value);
}
int orchfs_fstat(int fd, struct stat* value) {
  record_legacy_call();
  return ::fstat(fd, value);
}
int orchfs_truncate(const char* pathname, size_t length) {
  record_legacy_call();
  return ::truncate(host_path(pathname).c_str(), static_cast<off_t>(length));
}
int orchfs_ftruncate(int fd, size_t length) {
  record_legacy_call();
  return ::ftruncate(fd, static_cast<off_t>(length));
}
int orchfs_fsync(int fd) {
  record_legacy_call();
  return ::fsync(fd);
}
int orchfs_rename(const char* old_path, const char* new_path) {
  record_legacy_call();
  auto split = [](std::string_view path) {
    const auto slash = path.find_last_of('/');
    return std::pair{
        slash == std::string_view::npos
            ? std::string_view(".")
            : (slash == 0 ? std::string_view("/") : path.substr(0, slash)),
        slash == std::string_view::npos ? path : path.substr(slash + 1)};
  };
  if (old_path == nullptr || new_path == nullptr || *old_path == '\0' ||
      *new_path == '\0') {
    errno = ENOENT;
    return -1;
  }
  const auto [old_parent, old_name] = split(old_path);
  const auto [new_parent, new_name] = split(new_path);
  if (old_name.empty() || new_name.empty() || old_name == "." ||
      old_name == ".." || new_name == "." || new_name == "..") {
    errno = EINVAL;
    return -1;
  }
  if (old_name.size() > 230 || new_name.size() > 230) {
    errno = ENAMETOOLONG;
    return -1;
  }
  if (old_parent != new_parent) {
    errno = EXDEV;
    return -1;
  }
  if (::access(host_path(new_path).c_str(), F_OK) == 0) {
    errno = EEXIST;
    return -1;
  }
  return ::rename(host_path(old_path).c_str(), host_path(new_path).c_str());
}

int submit_read_data_from_devs(
    void* destination, int64_t length, int64_t offset,
    void (*completion)(void*, int, size_t), void* context) {
  (void)destination;
  (void)offset;
  completion(context, 0, static_cast<size_t>(length));
  return 0;
}

int submit_write_data_to_devs(
    const void* source, int64_t length, int64_t offset,
    void (*completion)(void*, int, size_t), void* context) {
  (void)source;
  (void)offset;
  completion(context, 0, static_cast<size_t>(length));
  return 0;
}

int submit_device_sync(void (*completion)(void*, int, size_t), void* context) {
  completion(context, 0, 0);
  return 0;
}

int orchfs_device_register_dma_region(void* address, size_t length) {
  return address != nullptr && length != 0 ? 0 : EINVAL;
}

int orchfs_device_unregister_dma_region(void* address, size_t length) {
  return address != nullptr && length != 0 ? 0 : EINVAL;
}

int orchfs_device_effective_write_durability(void) {
  return ORCHFS_DEVICE_DURABILITY_COMPLETION;
}
}  // extern "C"

int main(int argc, char* argv[]) {
  require(orchfs::async::repro_trace::error_from_status(-EIO) == EIO &&
              orchfs::async::repro_trace::error_from_status(
                  std::numeric_limits<std::int32_t>::min()) ==
                  static_cast<int>(std::errc::protocol_error),
          "trace status conversion overflowed or changed errno magnitude");
  if (argc == 4 && std::strcmp(argv[1], "--benchmark-client") == 0) {
    char* end = nullptr;
    errno = 0;
    const unsigned long long run_index = std::strtoull(argv[3], &end, 10);
    if (errno != 0 || end == argv[3] || *end != '\0' || run_index == 0 ||
        run_index > std::numeric_limits<std::size_t>::max()) {
      std::fprintf(stderr, "invalid benchmark run index\n");
      return 1;
    }
    return run_benchmark_client(argv[2],
                                static_cast<std::size_t>(run_index));
  }
  if (argc == 5 &&
      std::strcmp(argv[1], "--preferred-lane-client") == 0) {
    return run_preferred_lane_client(argv[2], argv[3], argv[4]);
  }

  const char* benchmark_value = std::getenv("ORCHFS_RUN_ASYNC_BENCHMARK");
  const bool run_benchmark =
      benchmark_value != nullptr && std::strcmp(benchmark_value, "0") != 0;
  const char* skip_wrapper_value = std::getenv("ORCHFS_SKIP_WRAPPER_TEST");
  const bool skip_wrapper = skip_wrapper_value != nullptr &&
      std::strcmp(skip_wrapper_value, "0") != 0;

  std::array<char, 64> root_template{};
  std::strcpy(root_template.data(), "/tmp/orchfs-async-e2e-XXXXXX");
  char* created_root = ::mkdtemp(root_template.data());
  if (created_root == nullptr) {
    std::perror("mkdtemp");
    return 1;
  }
  root_path = created_root;
  const std::string endpoint = root_path + "/control.sock";

  const pid_t child = ::fork();
  if (child < 0) {
    std::perror("fork");
    return 1;
  }
  if (child == 0) {
    const int result = run_client(endpoint);
    std::fflush(nullptr);
    _exit(result);
  }

  const pid_t wrapper_child = skip_wrapper ? -1 : ::fork();
  if (!skip_wrapper && wrapper_child < 0) {
    std::perror("fork wrapper client");
    (void)::kill(child, SIGKILL);
    (void)::waitpid(child, nullptr, 0);
    return 1;
  }
  if (!skip_wrapper && wrapper_child == 0) {
    const int wrapper_result = run_wrapper_client(endpoint);
    std::fflush(nullptr);
    _exit(wrapper_result);
  }

  int result = 1;
  try {
    orchfs::async::RuntimeOptions runtime_options;
    runtime_options.worker_count = run_benchmark ? benchmark_stream_count : 3;
    if (run_benchmark) {
      runtime_options.cpu_set =
          benchmark_cpu_set("ORCHFS_ASYNC_BENCHMARK_SERVER_CPUS");
      runtime_options.spin_before_park = benchmark_spin_count();
    }
    auto created = orchfs::async::Runtime::create(std::move(runtime_options));
    require(static_cast<bool>(created), "server Runtime::create failed");
    auto runtime = std::move(created).value();

    orchfs::async::ServerOptions server_options;
    server_options.endpoint = endpoint;
    server_options.lane_count = 4;
    server_options.ring_capacity = 64;
    server_options.data_slot_size =
        run_benchmark
            ? benchmark_block_size() + sizeof(orchfs::async::RpcRequest)
            : 4096;
    server_options.filesystem = std::make_shared<HostAsyncFilesystem>();
    auto started = orchfs::async::Server::start(*runtime, server_options);
    require(static_cast<bool>(started), "Server::start failed");
    auto server = std::move(started).value();

    int status = 0;
    require(::waitpid(child, &status, 0) == child, "waitpid failed");
    require(WIFEXITED(status) && WEXITSTATUS(status) == 0,
            "client process failed");
    require(synchronous_write_sync_count.load(std::memory_order_relaxed) == 1,
            "O_SYNC write did not execute exactly one durability fence");
#ifdef O_DSYNC
    require(data_synchronous_write_sync_count.load(
                std::memory_order_relaxed) == 1,
            "O_DSYNC write did not execute exactly one durability fence");
#endif
    if (!skip_wrapper) {
      require(adapter_fsync_sync_count.load(std::memory_order_relaxed) == 1,
              "adapter fsync did not execute exactly one sync RPC");
    }
    orchfs::async::ServerSessionStats prior_session_stats;
    if (!skip_wrapper) {
      const std::string reconnect_ready =
          root_path + "/.adapter-reconnect-ready";
      const std::string reconnect_continue =
          root_path + "/.adapter-reconnect-continue";
      for (int retry = 0;
           retry < 60000 && ::access(reconnect_ready.c_str(), F_OK) != 0;
           ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      require(::access(reconnect_ready.c_str(), F_OK) == 0,
              "wrapper client did not reach the reconnect fixture");

      for (int retry = 0; retry < 5000; ++retry) {
        prior_session_stats = server->session_stats();
        if (prior_session_stats.retired >= session_churn_count() &&
            prior_session_stats.active <= 1) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      require(prior_session_stats.retired >= session_churn_count() &&
                  prior_session_stats.active <= 1,
              "server did not retire direct-client sessions before restart");
      server->request_stop();
      require(static_cast<bool>(server->join()),
              "Server::join failed during adapter reconnect fixture");
      prior_session_stats = server->session_stats();
      require(prior_session_stats.active == 0 &&
                  prior_session_stats.dma_regions == 0 &&
                  prior_session_stats.dma_registrations ==
                      prior_session_stats.dma_unregistrations,
              "server restart left prior session resources active");
      server.reset();

      auto restarted =
          orchfs::async::Server::start(*runtime, server_options);
      require(static_cast<bool>(restarted),
              "Server::start failed during adapter reconnect fixture");
      server = std::move(restarted).value();
      const int reconnect_marker = ::open(
          reconnect_continue.c_str(), O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
      require(reconnect_marker >= 0 && ::close(reconnect_marker) == 0,
              "adapter reconnect continue marker failed");

      int wrapper_status = 0;
      require(::waitpid(wrapper_child, &wrapper_status, 0) == wrapper_child,
              "waitpid wrapper client failed");
      require(WIFEXITED(wrapper_status) && WEXITSTATUS(wrapper_status) == 0,
              "wrapper client process failed");
      require(durable_adapter_fsync_sync_count.load(
                  std::memory_order_relaxed) == 0,
              "durable-write capability issued a redundant sync RPC");
    }

    exercise_preferred_lane_routing(endpoint, *server, *runtime);

    orchfs::async::ServerSessionStats session_stats;
    orchfs::async::RuntimePollerStats server_poller_stats;
    for (int retry = 0; retry < 5000; ++retry) {
      session_stats = server->session_stats();
      server_poller_stats = runtime->poller_stats();
      if (session_stats.active == 0 &&
          server_poller_stats.generations <= runtime->worker_count()) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    require(session_stats.active == 0,
            "session churn left active server sessions");
    require(prior_session_stats.retired + session_stats.retired >=
                session_churn_count(),
            "server lost session retirement events");
    require(prior_session_stats.dma_regions + session_stats.dma_regions == 0,
            "session churn leaked active DMA regions");
    require(prior_session_stats.dma_registrations +
                session_stats.dma_registrations ==
                prior_session_stats.dma_unregistrations +
                    session_stats.dma_unregistrations,
            "session churn left DMA registrations unbalanced");
    if (ipc_hugepages_requested()) {
      require(prior_session_stats.dma_registrations +
                      session_stats.dma_registrations >=
                  session_churn_count(),
              "hugepage session churn did not exercise DMA registration");
    }
    require(server_poller_stats.generations <= runtime->worker_count(),
            "server Runtime retained historical poller generations");
    require(server_poller_stats.active_pollers == 1,
            "session churn leaked active server pollers");

    if (run_benchmark) {
      const std::size_t repetitions = benchmark_repetitions();
      const std::size_t retired_before_benchmark = session_stats.retired;
      for (std::size_t run_index = 1; run_index <= repetitions; ++run_index) {
        const std::string run_text = std::to_string(run_index);
        const pid_t benchmark_child = ::fork();
        require(benchmark_child >= 0, "fork benchmark client failed");
        if (benchmark_child == 0) {
          ::execl("/proc/self/exe", argv[0], "--benchmark-client",
                  endpoint.c_str(), run_text.c_str(),
                  static_cast<char*>(nullptr));
          std::perror("exec benchmark client");
          _exit(127);
        }
        int benchmark_status = 0;
        require(::waitpid(benchmark_child, &benchmark_status, 0) ==
                    benchmark_child,
                "waitpid benchmark client failed");
        require(WIFEXITED(benchmark_status) &&
                    WEXITSTATUS(benchmark_status) == 0,
                "benchmark client process failed");
      }
      for (int retry = 0; retry < 5000; ++retry) {
        session_stats = server->session_stats();
        server_poller_stats = runtime->poller_stats();
        if (session_stats.active == 0 &&
            server_poller_stats.generations <= runtime->worker_count()) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      require(session_stats.active == 0,
              "repeated benchmark left active server sessions");
      require(session_stats.retired >=
                  retired_before_benchmark + repetitions,
              "repeated benchmark lost session retirement events");
      require(server_poller_stats.generations <= runtime->worker_count() &&
                  server_poller_stats.active_pollers == 1,
              "repeated benchmark leaked server pollers");
    }

    const auto cleanup_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (active_legacy_handles.load(std::memory_order_acquire) != 0 &&
           std::chrono::steady_clock::now() < cleanup_deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    require(active_legacy_handles.load(std::memory_order_acquire) == 0,
            "disconnect or explicit shutdown leaked legacy handles");
    require(legacy_call_count.load(std::memory_order_relaxed) != 0,
            "legacy mocks were not exercised");
    require(legacy_called_on_runtime.load(std::memory_order_relaxed),
            "AsyncFilesystem mock was not driven by the Runtime");
    require(namespace_handle_call_count.load(std::memory_order_relaxed) >= 2,
            "handle-relative namespace paths were not exercised");
    require(!namespace_handle_called_off_owner.load(std::memory_order_relaxed),
            "handle-relative namespace work escaped Runtime worker 0");
    require(lifecycle_call_count.load(std::memory_order_relaxed) != 0,
            "filesystem lifecycle paths were not exercised");
    require(!lifecycle_called_off_owner.load(std::memory_order_relaxed),
            "filesystem lifecycle work escaped Runtime worker 0");
    require(inode_owner_call_count.load(std::memory_order_relaxed) != 0,
            "inode-owned filesystem paths were not exercised");
    require(!inode_called_off_owner.load(std::memory_order_relaxed),
            "inode filesystem work escaped its Runtime owner");

    exercise_completion_backpressure(endpoint);
    exercise_cached_directory_dispatch(endpoint, *runtime);

    const int stalled_client = connect_without_hello(endpoint);
    const auto healthy_connect_start = std::chrono::steady_clock::now();
    {
      auto healthy_transport = connect_raw(endpoint);
      require(static_cast<bool>(healthy_transport),
              "healthy client did not pass a stalled handshake");
    }
    require(std::chrono::steady_clock::now() - healthy_connect_start <
                std::chrono::seconds(2),
            "stalled hello blocked later clients indefinitely");
    ::close(stalled_client);

    auto saturated_transport = make_saturated_session(endpoint);
    require(active_legacy_handles.load(std::memory_order_acquire) == 1,
            "server-stop cleanup fixture was not opened");
    const int stop_stalled_client = connect_without_hello(endpoint);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const auto server_stop_start = std::chrono::steady_clock::now();
    server->request_stop();
    require(static_cast<bool>(server->join()), "Server::join failed");
    require(std::chrono::steady_clock::now() - server_stop_start <
                std::chrono::seconds(2),
            "Server::join blocked on a stalled hello or saturated CQ");
    ::close(stop_stalled_client);
    require(active_legacy_handles.load(std::memory_order_acquire) == 0,
            "Server::stop leaked a legacy handle");
    runtime->request_stop();
    require(static_cast<bool>(runtime->join()), "server Runtime::join failed");
    result = 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "server failure: %s\n", error.what());
    (void)::kill(child, SIGKILL);
    if (wrapper_child > 0) {
      (void)::kill(wrapper_child, SIGKILL);
    }
    (void)::waitpid(child, nullptr, 0);
    if (wrapper_child > 0) {
      (void)::waitpid(wrapper_child, nullptr, 0);
    }
  }

  std::error_code cleanup_error;
  std::filesystem::remove_all(root_path, cleanup_error);
  if (result == 0) {
    std::puts("async client/server tests passed");
  }
  return result;
}
