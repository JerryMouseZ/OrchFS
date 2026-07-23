#include "orchfs/async/detail/namespace_coordinator.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <utility>
#include <vector>

namespace {

using orchfs::async::InodeNumber;
using orchfs::async::RangeMode;
using orchfs::async::Result;
using orchfs::async::Runtime;
using orchfs::async::Task;
using orchfs::async::detail::NamespaceCoordinator;

[[noreturn]] void fail(const char* message) {
  std::fprintf(stderr, "namespace coordinator test failure: %s\n", message);
  std::abort();
}

void require(bool condition, const char* message) {
  if (!condition) {
    fail(message);
  }
}

void update_maximum(std::atomic<unsigned>& maximum,
                    unsigned value) noexcept {
  unsigned observed = maximum.load(std::memory_order_relaxed);
  while (observed < value &&
         !maximum.compare_exchange_weak(
             observed, value, std::memory_order_relaxed,
             std::memory_order_relaxed)) {
  }
}

Task<Result<void>> hold_parent(
    NamespaceCoordinator& coordinator, InodeNumber parent,
    std::atomic<unsigned>& active, std::atomic<unsigned>& maximum,
    std::atomic<bool>& release,
    RangeMode mode = RangeMode::write) {
  auto acquired = co_await coordinator.acquire_parent(
      parent, mode);
  if (!acquired) {
    co_return Result<void>::failure(acquired.error());
  }
  auto guard = std::move(acquired).value();
  const unsigned now = active.fetch_add(1, std::memory_order_acq_rel) + 1;
  update_maximum(maximum, now);
  while (!release.load(std::memory_order_acquire)) {
    auto yielded = co_await Runtime::yield();
    if (!yielded) {
      active.fetch_sub(1, std::memory_order_acq_rel);
      auto ignored = co_await guard.release();
      (void)ignored;
      co_return Result<void>::failure(yielded.error());
    }
  }
  active.fetch_sub(1, std::memory_order_acq_rel);
  co_return co_await guard.release();
}

Task<Result<void>> hold_rename(
    NamespaceCoordinator& coordinator, InodeNumber first,
    InodeNumber second, std::atomic<unsigned>& acquired_count,
    std::atomic<bool>& release) {
  auto acquired = co_await coordinator.acquire_rename_parents(first, second);
  if (!acquired) {
    co_return Result<void>::failure(acquired.error());
  }
  auto guard = std::move(acquired).value();
  acquired_count.fetch_add(1, std::memory_order_release);
  while (!release.load(std::memory_order_acquire)) {
    ORCHFS_TRYV(co_await Runtime::yield());
  }
  co_return co_await guard.release();
}

Task<Result<void>> hold_directory_set(
    NamespaceCoordinator& coordinator,
    std::array<InodeNumber, 3> directories,
    std::atomic<unsigned>& acquired_count,
    std::atomic<bool>& release) {
  auto acquired = co_await coordinator.acquire_directory_set(directories);
  if (!acquired) {
    co_return Result<void>::failure(acquired.error());
  }
  auto guard = std::move(acquired).value();
  acquired_count.fetch_add(1, std::memory_order_release);
  while (!release.load(std::memory_order_acquire)) {
    ORCHFS_TRYV(co_await Runtime::yield());
  }
  co_return co_await guard.release();
}

Task<Result<void>> verify_inode_state(NamespaceCoordinator& coordinator,
                                      InodeNumber inode) {
  auto acquired = co_await coordinator.acquire_inode_state(inode);
  if (!acquired) {
    co_return Result<void>::failure(acquired.error());
  }
  auto guard = std::move(acquired).value();
  ORCHFS_TRYV(coordinator.retain_locked(inode));
  ORCHFS_TRYV(coordinator.retain_locked(inode));
  ORCHFS_TRY(orphaned, coordinator.mark_orphan_if_open_locked(inode));
  if (!orphaned) {
    co_return Result<void>::failure(
        std::make_error_code(std::errc::state_not_recoverable));
  }
  ORCHFS_TRY(first, coordinator.release_reference_locked(inode));
  if (first != NamespaceCoordinator::ReleaseDisposition::reference_remains) {
    co_return Result<void>::failure(
        std::make_error_code(std::errc::state_not_recoverable));
  }
  ORCHFS_TRY(last, coordinator.release_reference_locked(inode));
  if (last != NamespaceCoordinator::ReleaseDisposition::delete_orphan) {
    co_return Result<void>::failure(
        std::make_error_code(std::errc::state_not_recoverable));
  }
  coordinator.finish_orphan_release_locked(inode);
  co_return co_await guard.release();
}

template <typename Predicate>
void wait_until(Predicate predicate, const char* message) {
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::seconds(5);
  while (!predicate()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      fail(message);
    }
    std::this_thread::yield();
  }
}

void join_all(std::vector<orchfs::async::JoinHandle<Result<void>>>& handles) {
  for (auto& handle : handles) {
    auto joined = std::move(handle).join();
    require(joined && joined.value(), "coordinator task failed");
  }
}

NamespaceCoordinator::SnapshotDentry snapshot_dentry(
    std::string_view name, InodeNumber inode, std::uint64_t offset,
    std::uint8_t type = 1) {
  require(name.size() <= orchfs::async::kDirectoryRecordNameCapacity,
          "test dentry name is too long");
  NamespaceCoordinator::SnapshotDentry entry{
      .dentry = NamespaceCoordinator::Dentry{
          .inode = inode, .offset = offset, .type = type},
      .name_length = static_cast<std::uint16_t>(name.size()),
  };
  std::memcpy(entry.name.data(), name.data(), name.size());
  return entry;
}

}  // namespace

int main() {
  orchfs::async::RuntimeOptions options;
  options.worker_count = 8;
  auto created = Runtime::create(std::move(options));
  require(static_cast<bool>(created), "Runtime create failed");
  auto runtime = std::move(created).value();
  NamespaceCoordinator coordinator(*runtime);

  std::atomic<unsigned> active{0};
  std::atomic<unsigned> maximum{0};
  std::atomic<bool> release{false};
  std::vector<orchfs::async::JoinHandle<Result<void>>> independent;
  for (InodeNumber parent = 100; parent < 108; ++parent) {
    auto submitted = runtime->submit(
        hold_parent(coordinator, parent, active, maximum, release));
    require(static_cast<bool>(submitted), "parent task submit failed");
    independent.push_back(std::move(submitted).value());
  }
  wait_until([&] { return active.load(std::memory_order_acquire) == 8; },
             "independent parents did not run concurrently");
  release.store(true, std::memory_order_release);
  join_all(independent);
  require(maximum.load(std::memory_order_acquire) == 8,
          "independent parent peak was not eight");

  active.store(0, std::memory_order_release);
  maximum.store(0, std::memory_order_release);
  release.store(false, std::memory_order_release);
  auto first = runtime->submit(
      hold_parent(coordinator, 200, active, maximum, release));
  require(static_cast<bool>(first), "first same-parent submit failed");
  wait_until([&] { return active.load(std::memory_order_acquire) == 1; },
             "first same-parent task did not acquire");
  auto second = runtime->submit(
      hold_parent(coordinator, 200, active, maximum, release));
  require(static_cast<bool>(second), "second same-parent submit failed");
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  require(active.load(std::memory_order_acquire) == 1,
          "same-parent writers overlapped");
  release.store(true, std::memory_order_release);
  std::vector<orchfs::async::JoinHandle<Result<void>>> same_parent;
  same_parent.push_back(std::move(first).value());
  same_parent.push_back(std::move(second).value());
  join_all(same_parent);

  active.store(0, std::memory_order_release);
  maximum.store(0, std::memory_order_release);
  release.store(false, std::memory_order_release);
  std::vector<orchfs::async::JoinHandle<Result<void>>> readers;
  for (unsigned index = 0; index < 2; ++index) {
    auto submitted = runtime->submit(hold_parent(
        coordinator, 210, active, maximum, release, RangeMode::read));
    require(static_cast<bool>(submitted), "same-parent reader submit failed");
    readers.push_back(std::move(submitted).value());
  }
  wait_until([&] { return active.load(std::memory_order_acquire) == 2; },
             "same-parent readers did not overlap");
  release.store(true, std::memory_order_release);
  join_all(readers);
  require(maximum.load(std::memory_order_acquire) == 2,
          "same-parent reader peak was not two");

  std::atomic<unsigned> rename_acquired{0};
  release.store(false, std::memory_order_release);
  auto disjoint_first = runtime->submit(
      hold_rename(coordinator, 301, 302, rename_acquired, release));
  auto disjoint_second = runtime->submit(
      hold_rename(coordinator, 303, 304, rename_acquired, release));
  require(disjoint_first && disjoint_second,
          "disjoint rename submit failed");
  wait_until(
      [&] { return rename_acquired.load(std::memory_order_acquire) == 2; },
      "disjoint rename locks did not overlap");
  release.store(true, std::memory_order_release);
  std::vector<orchfs::async::JoinHandle<Result<void>>> disjoint_renames;
  disjoint_renames.push_back(std::move(disjoint_first).value());
  disjoint_renames.push_back(std::move(disjoint_second).value());
  join_all(disjoint_renames);

  rename_acquired.store(0, std::memory_order_release);
  release.store(false, std::memory_order_release);
  auto forward = runtime->submit(
      hold_rename(coordinator, 311, 312, rename_acquired, release));
  auto reverse = runtime->submit(
      hold_rename(coordinator, 312, 311, rename_acquired, release));
  require(forward && reverse, "rename task submit failed");
  wait_until(
      [&] { return rename_acquired.load(std::memory_order_acquire) == 1; },
      "ordered rename lock did not acquire");
  release.store(true, std::memory_order_release);
  std::vector<orchfs::async::JoinHandle<Result<void>>> renames;
  renames.push_back(std::move(forward).value());
  renames.push_back(std::move(reverse).value());
  join_all(renames);
  require(rename_acquired.load(std::memory_order_acquire) == 2,
          "reverse rename lock did not complete");

  std::atomic<unsigned> set_acquired{0};
  release.store(false, std::memory_order_release);
  auto ordered = runtime->submit(hold_directory_set(
      coordinator, {321, 322, 323}, set_acquired, release));
  auto reverse_ordered = runtime->submit(hold_directory_set(
      coordinator, {323, 322, 321}, set_acquired, release));
  require(ordered && reverse_ordered, "directory-set submit failed");
  wait_until(
      [&] { return set_acquired.load(std::memory_order_acquire) == 1; },
      "directory set did not acquire");
  release.store(true, std::memory_order_release);
  std::vector<orchfs::async::JoinHandle<Result<void>>> directory_sets;
  directory_sets.push_back(std::move(ordered).value());
  directory_sets.push_back(std::move(reverse_ordered).value());
  join_all(directory_sets);
  require(set_acquired.load(std::memory_order_acquire) == 2,
          "reverse directory set did not complete");

  coordinator.cache_dentry(
      400, "child",
      NamespaceCoordinator::Dentry{
          .inode = 401, .offset = 256, .type = 1},
      512);
  const auto dentry = coordinator.find_dentry(400, "child");
  require(dentry && dentry->inode == 401 && dentry->offset == 256,
          "dentry cache lookup failed");
  coordinator.erase_dentry(400, "child", 512);
  require(!coordinator.find_dentry(400, "child"),
          "dentry cache erase failed");

  coordinator.cache_dentry(
      410, "first",
      NamespaceCoordinator::Dentry{
          .inode = 411, .offset = 0, .type = 1},
      512);
  coordinator.cache_dentry(
      410, "second",
      NamespaceCoordinator::Dentry{
          .inode = 412, .offset = 256, .type = 1},
      512);
  coordinator.mark_directory_complete(410, 512);
  require(coordinator.directory_complete(410, 512),
          "directory completeness was not published");
  auto initial_snapshot = coordinator.directory_snapshot(410, 512);
  require(initial_snapshot && initial_snapshot.value()->byte_size == 512 &&
              initial_snapshot.value()->entries.size() == 2 &&
              initial_snapshot.value()->entries[0].name_view() == "first" &&
              initial_snapshot.value()->entries[1].name_view() == "second",
          "complete canonical directory did not build a sorted snapshot");
  const auto initial_generation = coordinator.directory_generation(410);
  auto intrinsic_size_snapshot =
      coordinator.versioned_directory_snapshot(410);
  require(intrinsic_size_snapshot &&
              intrinsic_size_snapshot.value().generation ==
                  initial_generation &&
              intrinsic_size_snapshot.value().snapshot ==
                  initial_snapshot.value() &&
              intrinsic_size_snapshot.value().snapshot->byte_size == 512,
          "cached-read reload did not preserve the intrinsic byte size");

  std::vector<NamespaceCoordinator::SnapshotDentry> unsorted;
  unsorted.push_back(snapshot_dentry("tail", 423, 768));
  unsorted.push_back(snapshot_dentry("head", 421, 0));
  unsorted.push_back(snapshot_dentry("middle", 422, 256));
  auto published = coordinator.publish_directory(420, 1024,
                                                 std::move(unsorted));
  require(published && published.value()->byte_size == 1024 &&
              published.value()->entries[0].name_view() == "head" &&
              published.value()->entries[1].name_view() == "middle" &&
              published.value()->entries[2].name_view() == "tail",
          "full directory publish did not sort physical offsets");
  const auto old_snapshot = published.value();
  std::atomic<bool> snapshot_reader_started{false};
  std::atomic<bool> release_snapshot_reader{false};
  std::atomic<bool> snapshot_reader_valid{true};
  std::thread snapshot_reader([old_snapshot, &snapshot_reader_started,
                               &release_snapshot_reader,
                               &snapshot_reader_valid] {
    snapshot_reader_started.store(true, std::memory_order_release);
    while (!release_snapshot_reader.load(std::memory_order_acquire)) {
      if (old_snapshot->byte_size != 1024 ||
          old_snapshot->entries.size() != 3 ||
          old_snapshot->entries[2].name_view() != "tail") {
        snapshot_reader_valid.store(false, std::memory_order_release);
        break;
      }
      std::this_thread::yield();
    }
  });
  wait_until(
      [&] { return snapshot_reader_started.load(std::memory_order_acquire); },
      "snapshot reader did not start");
  require(coordinator.cache_dentry(
              420, "inserted",
              NamespaceCoordinator::Dentry{
                  .inode = 424, .offset = 512, .type = 1},
              1024),
          "complete directory update failed");
  require(coordinator.directory_complete(420, 1024),
          "writer update incorrectly downgraded a complete directory");
  auto updated_snapshot = coordinator.directory_snapshot(420, 1024);
  require(updated_snapshot && updated_snapshot.value() != old_snapshot &&
              updated_snapshot.value()->entries.size() == 4 &&
              updated_snapshot.value()->entries[2].name_view() == "inserted",
          "writer update did not lazily replace the immutable snapshot");
  require(old_snapshot->entries.size() == 3 &&
              old_snapshot->entries[2].name_view() == "tail",
          "snapshot invalidation changed an outstanding shared_ptr");
  release_snapshot_reader.store(true, std::memory_order_release);
  snapshot_reader.join();
  require(snapshot_reader_valid.load(std::memory_order_acquire),
          "concurrent invalidation changed an old directory snapshot");

  coordinator.erase_dentry(420, "inserted", 1024);
  auto erased_snapshot = coordinator.directory_snapshot(420, 1024);
  require(erased_snapshot && erased_snapshot.value()->entries.size() == 3 &&
              old_snapshot->entries.size() == 3,
          "complete directory erase did not preserve snapshot isolation");
  const auto generation_before_missing_erase =
      coordinator.directory_generation(420);
  coordinator.erase_dentry(420, "missing", 1024);
  require(!coordinator.directory_complete(420, 1024) &&
              !coordinator.directory_snapshot(420, 1024) &&
              coordinator.directory_generation(420) >
                  generation_before_missing_erase,
          "missing erase did not downgrade an inconsistent complete index");

  std::vector<NamespaceCoordinator::SnapshotDentry> duplicate_offset;
  duplicate_offset.push_back(snapshot_dentry("one", 431, 0));
  duplicate_offset.push_back(snapshot_dentry("two", 432, 0));
  require(!coordinator.publish_directory(
              430, 512, std::move(duplicate_offset)),
          "duplicate directory offsets were accepted");
  std::vector<NamespaceCoordinator::SnapshotDentry> duplicate_name;
  duplicate_name.push_back(snapshot_dentry("same", 441, 0));
  duplicate_name.push_back(snapshot_dentry("same", 442, 256));
  require(!coordinator.publish_directory(
              440, 512, std::move(duplicate_name)),
          "duplicate directory names were accepted");
  std::vector<NamespaceCoordinator::SnapshotDentry> misaligned_offset;
  misaligned_offset.push_back(snapshot_dentry("bad", 446, 128));
  require(!coordinator.publish_directory(
              445, 512, std::move(misaligned_offset)),
          "misaligned directory offset was accepted");
  std::vector<NamespaceCoordinator::SnapshotDentry> invalid_length(1);
  invalid_length.front().dentry =
      NamespaceCoordinator::Dentry{.inode = 448, .offset = 0, .type = 1};
  invalid_length.front().name_length = static_cast<std::uint16_t>(
      invalid_length.front().name.size() + 1);
  require(!coordinator.publish_directory(
              447, 512, std::move(invalid_length)),
          "invalid directory name length was accepted");

  std::vector<NamespaceCoordinator::SnapshotDentry> canonical;
  canonical.push_back(snapshot_dentry("left", 461, 0));
  canonical.push_back(snapshot_dentry("right", 462, 256));
  require(static_cast<bool>(coordinator.publish_directory(
              460, 512, std::move(canonical))),
          "canonical collision fixture did not publish");
  require(!coordinator.cache_dentry(
              460, "collision",
              NamespaceCoordinator::Dentry{
                  .inode = 463, .offset = 0, .type = 1},
              512) &&
              !coordinator.directory_complete(460, 512),
          "writer offset collision did not downgrade the canonical index");

  const std::string embedded_nul_name{"bad\0name", 8};
  require(!coordinator.cache_dentry(
              470, embedded_nul_name,
              NamespaceCoordinator::Dentry{
                  .inode = 471, .offset = 0, .type = 1},
              256) &&
              !coordinator.find_dentry(470, embedded_nul_name),
          "embedded-NUL directory name entered the canonical index");

  std::vector<NamespaceCoordinator::SnapshotDentry> sized;
  sized.push_back(snapshot_dentry("only", 451, 0));
  require(static_cast<bool>(
              coordinator.publish_directory(450, 256, std::move(sized))),
          "authoritative-size snapshot publish failed");
  require(!coordinator.directory_snapshot(450, 512) &&
              !coordinator.directory_complete(450, 256),
          "byte-size mismatch did not invalidate the canonical index");

  orchfs::async::FileStat snapshot{};
  snapshot.inode = 501;
  snapshot.size = 4096;
  coordinator.publish_snapshot(501, snapshot);
  const auto cached = coordinator.cached_snapshot(501);
  require(cached && cached.value().size == 4096,
          "snapshot cache lookup failed");
  coordinator.erase_snapshot(501);
  require(!coordinator.cached_snapshot(501),
          "snapshot cache erase failed");

  auto state = runtime->submit(verify_inode_state(coordinator, 601));
  require(static_cast<bool>(state), "inode state task submit failed");
  auto state_result = std::move(state).value().join();
  require(state_result && state_result.value(),
          "inode state lifecycle failed");

  runtime->request_stop();
  require(static_cast<bool>(runtime->join()), "Runtime join failed");
  return 0;
}
