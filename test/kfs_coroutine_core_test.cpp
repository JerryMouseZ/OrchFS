#include "orchfs/async/kfs_coroutine_core.hpp"
#include "orchfs/async/runtime.hpp"
#include "orchfs/repro_trace.h"

extern "C" {
#include "../KernelFS/async_device.h"
#include "../LibFS/kfs_core_api.h"
#include "../LibFS/lib_log.h"
#include "../LibFS/migrate.h"
}

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <memory>
#include <mutex>
#include <new>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <thread>
#include <utility>
#include <vector>

namespace {

constexpr std::size_t kPageSize = 4096;
constexpr std::size_t kBlockSize = 32 * 1024;
constexpr std::size_t kPageCount = kBlockSize / kPageSize;
constexpr std::size_t kPmemSize = 16 * 1024 * 1024;
constexpr std::size_t kMetadataBase = 8 * 1024 * 1024;
constexpr std::int64_t kInode = 7;
// Namespace fixture inodes. Runtime::owner_for places kInode and kSiblingInode
// on one worker of the two-worker Runtime and kPeerInode on the other, which
// is what makes an operation taken under the root's locks retire blocks held
// by a shard the operation cannot reach.
constexpr std::int64_t kPeerInode = 11;
constexpr std::int64_t kSiblingInode = 9;
constexpr std::size_t kPeerDeviceBase = 1024 * 1024;
constexpr std::size_t kSiblingDeviceBase = 2 * 1024 * 1024;
constexpr std::size_t kFixtureFileCount = 3;

struct BlockState {
  std::int64_t type{ORCHFS_CORE_EMPTY_BLOCK};
  std::int64_t ssd_offset{-1};
  std::array<std::int64_t, kPageCount> nvm{};
  std::array<std::int64_t, kPageCount> metadata{};

  BlockState() {
    nvm.fill(-1);
    metadata.fill(-1);
  }
};

struct FileState {
  std::int64_t size{};
  std::int32_t type{ORCHFS_CORE_REGULAR};
  std::vector<BlockState> blocks;
};

FileState file_state;
// Only reachable while the namespace fixture is installed, so every other
// fixture keeps reporting ENOENT for anything other than kInode.
FileState peer_state;
FileState sibling_state;
bool namespace_fixture_active{false};
std::vector<std::byte> pmem(kPmemSize);
std::vector<std::byte> device(4 * 1024 * 1024);
std::atomic<int> device_error{0};
std::atomic<int> device_write_error{0};
std::atomic<int> device_flush_error{0};
std::atomic<int> device_durability{ORCHFS_DEVICE_DURABILITY_COMPLETION};
std::atomic<std::size_t> device_flush_count{0};
std::atomic<std::size_t> device_write_count{0};
std::atomic<std::size_t> device_write_bytes{0};
std::atomic<bool> fail_allocation{false};
std::atomic<bool> migration_candidate{false};
std::atomic<std::size_t> block_query_count{0};
std::atomic<std::size_t> strata_ensure_count{0};
std::atomic<std::size_t> strata_ensure_fail_ordinal{
    std::numeric_limits<std::size_t>::max()};
std::atomic<bool> strata_ensure_leaves_ssd{false};
std::atomic<std::size_t> transaction_create_count{0};
std::atomic<std::size_t> transaction_commit_count{0};
std::atomic<std::size_t> transaction_abort_count{0};
std::atomic<int> transaction_commit_error{0};
std::atomic<bool> transaction_commit_paused{false};
std::atomic<bool> transaction_commit_entered{false};
std::atomic<std::size_t> inode_snapshot_count{0};
std::atomic<std::size_t> device_read_count{0};
std::atomic<std::size_t> device_fail_after_reads{
    std::numeric_limits<std::size_t>::max()};
std::atomic<std::int64_t> first_device_read_offset{-1};
std::atomic<std::size_t> event_sequence{0};
std::atomic<std::size_t> last_device_write_sequence{0};
std::atomic<std::size_t> last_flush_sequence{0};
std::atomic<std::size_t> last_persist_sequence{0};
std::atomic<std::size_t> last_commit_sequence{0};
std::atomic<std::size_t> last_commit_finish_sequence{0};
std::atomic<std::size_t> dma_registrations{0};
std::atomic<int> dma_registration_error{0};
std::atomic<std::size_t> last_set_size_worker{
    std::numeric_limits<std::size_t>::max()};
thread_local orchfs_log_transaction* bound_transaction{};

struct PendingPmem {
  std::int64_t offset{};
  std::vector<std::byte> bytes;
};

// Holding device reads lets a test place a mutation between a cache fill's
// submission and its completion, which is the only window in which an
// invalidation has to reach a block that no lookup can see yet.
struct PendingRead {
  void* destination{};
  std::int64_t offset{};
  std::int64_t length{};
  orchfs_device_completion_fn completion{};
  void* context{};
};

std::atomic<bool> device_read_deferred{false};
std::atomic<std::size_t> deferred_read_count{0};
std::mutex deferred_read_mutex;
std::vector<PendingRead> deferred_reads;

[[noreturn]] void fail(std::string_view message) {
  std::fprintf(stderr, "KFS coroutine core test failure: %.*s\n",
               static_cast<int>(message.size()), message.data());
  std::abort();
}

void require(bool condition, std::string_view message) {
  if (!condition) {
    fail(message);
  }
}

// True when the mapping holding address is served by hugetlb pages, which
// smaps reports through a KernelPageSize of at least 2 MiB. A transparent
// hugepage keeps the 4 KiB kernel page size and is deliberately not accepted.
bool pinned_hugepage_backed(const void* address) {
  std::FILE* maps = std::fopen("/proc/self/smaps", "r");
  if (maps == nullptr) {
    return false;
  }
  const auto wanted = reinterpret_cast<std::uintptr_t>(address);
  char line[512];
  bool inside = false;
  bool huge = false;
  while (std::fgets(line, sizeof(line), maps) != nullptr) {
    unsigned long long start = 0;
    unsigned long long end = 0;
    if (std::sscanf(line, "%llx-%llx", &start, &end) == 2 &&
        std::strchr(line, ' ') != nullptr) {
      inside = start <= wanted && wanted < end;
      continue;
    }
    unsigned long long kilobytes = 0;
    if (inside && std::sscanf(line, "KernelPageSize: %llu", &kilobytes) == 1) {
      huge = kilobytes >= 2048;
      break;
    }
  }
  std::fclose(maps);
  return huge;
}

std::byte pattern(std::size_t position) {
  return static_cast<std::byte>((position * 131 + 17) % 251);
}

BlockState virtual_block(std::size_t block) {
  BlockState state;
  state.type = ORCHFS_CORE_VIRTUAL_BLOCK;
  for (std::size_t page = 0; page < kPageCount; ++page) {
    state.nvm[page] = static_cast<std::int64_t>(
        block * kBlockSize + page * kPageSize);
  }
  return state;
}

BlockState ssd_block_at(std::size_t block, std::size_t device_base) {
  BlockState state;
  state.type = ORCHFS_CORE_SSD_BLOCK;
  state.ssd_offset =
      static_cast<std::int64_t>(device_base + block * kBlockSize);
  return state;
}

BlockState ssd_block(std::size_t block) { return ssd_block_at(block, 0); }

FileState* state_for(std::int64_t inode) noexcept {
  if (inode == kInode) {
    return &file_state;
  }
  if (!namespace_fixture_active) {
    return nullptr;
  }
  if (inode == kPeerInode) {
    return &peer_state;
  }
  if (inode == kSiblingInode) {
    return &sibling_state;
  }
  return nullptr;
}

std::array<FileState*, kFixtureFileCount> fixture_states() noexcept {
  return {&file_state, &peer_state, &sibling_state};
}

void reset_write_observation() {
  device_write_error.store(0, std::memory_order_release);
  device_flush_error.store(0, std::memory_order_release);
  device_write_count.store(0, std::memory_order_release);
  device_write_bytes.store(0, std::memory_order_release);
  strata_ensure_fail_ordinal.store(
      std::numeric_limits<std::size_t>::max(), std::memory_order_release);
  strata_ensure_leaves_ssd.store(false, std::memory_order_release);
  transaction_create_count.store(0, std::memory_order_release);
  transaction_commit_count.store(0, std::memory_order_release);
  transaction_abort_count.store(0, std::memory_order_release);
  transaction_commit_error.store(0, std::memory_order_release);
  transaction_commit_paused.store(false, std::memory_order_release);
  transaction_commit_entered.store(false, std::memory_order_release);
  event_sequence.store(0, std::memory_order_release);
  last_device_write_sequence.store(0, std::memory_order_release);
  last_flush_sequence.store(0, std::memory_order_release);
  last_persist_sequence.store(0, std::memory_order_release);
  last_commit_sequence.store(0, std::memory_order_release);
  last_commit_finish_sequence.store(0, std::memory_order_release);
}

void reset_path_observation() {
  reset_write_observation();
  device_error.store(0, std::memory_order_release);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_COMPLETION,
                          std::memory_order_release);
  device_flush_count.store(0, std::memory_order_release);
  block_query_count.store(0, std::memory_order_release);
  strata_ensure_count.store(0, std::memory_order_release);
  device_read_count.store(0, std::memory_order_release);
  device_fail_after_reads.store(std::numeric_limits<std::size_t>::max(),
                                std::memory_order_release);
  first_device_read_offset.store(-1, std::memory_order_release);
}

std::size_t allocated_strata_pages() {
  std::size_t count = 0;
  for (const auto& block : file_state.blocks) {
    if (block.type != ORCHFS_CORE_STRATA_BLOCK) {
      continue;
    }
    count += static_cast<std::size_t>(std::count_if(
        block.nvm.begin(), block.nvm.end(),
        [](std::int64_t offset) { return offset >= 0; }));
  }
  return count;
}

std::size_t record_event() {
  return event_sequence.fetch_add(1, std::memory_order_acq_rel) + 1;
}

void reset_ssd(std::size_t size) {
  file_state = {};
  file_state.size = static_cast<std::int64_t>(size);
  file_state.type = ORCHFS_CORE_REGULAR;
  file_state.blocks.resize((size + kBlockSize - 1) / kBlockSize);
  std::fill(pmem.begin(), pmem.end(), std::byte{});
  std::fill(device.begin(), device.end(), std::byte{});
  for (std::size_t block = 0; block < file_state.blocks.size(); ++block) {
    file_state.blocks[block] = ssd_block(block);
  }
  for (std::size_t i = 0; i < size; ++i) {
    device[i] = pattern(i);
  }
  device_error.store(0, std::memory_order_release);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_COMPLETION,
                          std::memory_order_release);
  device_flush_count.store(0, std::memory_order_release);
  fail_allocation.store(false, std::memory_order_release);
  strata_ensure_count.store(0, std::memory_order_release);
  device_read_count.store(0, std::memory_order_release);
  device_fail_after_reads.store(std::numeric_limits<std::size_t>::max(),
                                std::memory_order_release);
  first_device_read_offset.store(-1, std::memory_order_release);
  reset_write_observation();
}

void reset_virtual(std::size_t size) {
  file_state = {};
  file_state.size = static_cast<std::int64_t>(size);
  file_state.type = ORCHFS_CORE_REGULAR;
  file_state.blocks.resize((size + kBlockSize - 1) / kBlockSize);
  std::fill(pmem.begin(), pmem.end(), std::byte{});
  std::fill(device.begin(), device.end(), std::byte{});
  for (std::size_t block = 0; block < file_state.blocks.size(); ++block) {
    file_state.blocks[block] = virtual_block(block);
  }
  device_error.store(0, std::memory_order_release);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_COMPLETION,
                          std::memory_order_release);
  device_flush_count.store(0, std::memory_order_release);
  fail_allocation.store(false, std::memory_order_release);
  strata_ensure_count.store(0, std::memory_order_release);
  device_read_count.store(0, std::memory_order_release);
  device_fail_after_reads.store(std::numeric_limits<std::size_t>::max(),
                                std::memory_order_release);
  first_device_read_offset.store(-1, std::memory_order_release);
  reset_write_observation();
}

void reset_directory_ssd(std::span<const orchfs_core_dirent> entries) {
  const std::size_t size = entries.size_bytes();
  require(size <= device.size(), "directory fixture exceeds fake device");
  file_state = {};
  file_state.size = static_cast<std::int64_t>(size);
  file_state.type = ORCHFS_CORE_DIRECTORY;
  file_state.blocks.resize((size + kBlockSize - 1) / kBlockSize);
  std::fill(pmem.begin(), pmem.end(), std::byte{});
  std::fill(device.begin(), device.end(), std::byte{});
  for (std::size_t block = 0; block < file_state.blocks.size(); ++block) {
    file_state.blocks[block] = ssd_block(block);
  }
  std::memcpy(device.data(), entries.data(), size);
  device_error.store(0, std::memory_order_release);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_COMPLETION,
                          std::memory_order_release);
  device_flush_count.store(0, std::memory_order_release);
  fail_allocation.store(false, std::memory_order_release);
  strata_ensure_count.store(0, std::memory_order_release);
  device_read_count.store(0, std::memory_order_release);
  device_fail_after_reads.store(std::numeric_limits<std::size_t>::max(),
                                std::memory_order_release);
  first_device_read_offset.store(-1, std::memory_order_release);
  reset_write_observation();
}

void fill_device_region(std::size_t base, std::size_t bytes,
                        std::size_t variant) {
  require(base + bytes <= device.size(), "device region exceeds fake device");
  for (std::size_t index = 0; index < bytes; ++index) {
    device[base + index] = pattern(index + variant * 7919);
  }
}

// A root directory holding two regular files whose inode owners differ, so an
// operation taken under the root's locks reaches a file cached on the other
// worker's shard.
void reset_namespace_fixture(std::size_t regular_blocks) {
  std::array<orchfs_core_dirent, 2> entries{};
  const auto name_entry = [&](std::size_t slot, std::int64_t inode,
                              std::string_view name) {
    auto& entry = entries[slot];
    entry.inode = inode;
    entry.offset = static_cast<std::int64_t>(slot * ORCHFS_CORE_DIRENT_SIZE);
    entry.name_length = static_cast<std::uint16_t>(name.size());
    entry.type = ORCHFS_CORE_REGULAR;
    std::memcpy(entry.name, name.data(), name.size());
  };
  name_entry(0, kPeerInode, "peer");
  name_entry(1, kSiblingInode, "sibling");

  const std::size_t directory_bytes = entries.size() * ORCHFS_CORE_DIRENT_SIZE;
  file_state = {};
  file_state.size = static_cast<std::int64_t>(directory_bytes);
  file_state.type = ORCHFS_CORE_DIRECTORY;
  file_state.blocks.resize(1);
  file_state.blocks[0] = ssd_block(0);
  std::fill(pmem.begin(), pmem.end(), std::byte{});
  std::fill(device.begin(), device.end(), std::byte{});
  std::memcpy(device.data(), entries.data(), directory_bytes);

  const auto build_regular = [&](FileState& file, std::size_t base,
                                 std::size_t variant) {
    file = {};
    file.type = ORCHFS_CORE_REGULAR;
    file.size = static_cast<std::int64_t>(regular_blocks * kBlockSize);
    file.blocks.resize(regular_blocks);
    for (std::size_t block = 0; block < regular_blocks; ++block) {
      file.blocks[block] = ssd_block_at(block, base);
    }
    fill_device_region(base, regular_blocks * kBlockSize, variant);
  };
  build_regular(peer_state, kPeerDeviceBase, 1);
  build_regular(sibling_state, kSiblingDeviceBase, 2);
  namespace_fixture_active = true;
  reset_path_observation();
}

void await_deferred_reads(std::size_t count) {
  for (std::size_t spins = 0; spins < 200000; ++spins) {
    if (deferred_read_count.load(std::memory_order_acquire) >= count) {
      return;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  fail("deferred device reads never reached the fake device");
}

void complete_deferred_reads() {
  std::vector<PendingRead> taken;
  {
    std::lock_guard lock(deferred_read_mutex);
    taken.swap(deferred_reads);
  }
  deferred_read_count.store(0, std::memory_order_release);
  device_read_deferred.store(false, std::memory_order_release);
  for (const auto& request : taken) {
    std::memcpy(request.destination, device.data() + request.offset,
                static_cast<std::size_t>(request.length));
    request.completion(request.context, 0,
                       static_cast<std::size_t>(request.length));
  }
}

void reset_device_read_observation() {
  device_read_count.store(0, std::memory_order_release);
  first_device_read_offset.store(-1, std::memory_order_release);
}

void copy_mapping(const FileState& file, std::size_t block,
                  orchfs_core_block* output) {
  const auto& state = file.blocks[block];
  output->type = state.type;
  output->ssd_device_offset = state.ssd_offset;
  output->file_block = static_cast<std::int64_t>(block);
  std::copy(state.nvm.begin(), state.nvm.end(), output->nvm_page_offset);
  std::copy(state.metadata.begin(), state.metadata.end(),
            output->buffer_metadata_offset);
}

template <typename T>
orchfs::async::Result<T> run(
    orchfs::async::Runtime& runtime,
    orchfs::async::Task<orchfs::async::Result<T>> task) {
  auto submitted = runtime.submit(std::move(task));
  require(static_cast<bool>(submitted), "Runtime submit failed");
  auto joined = std::move(submitted).value().join();
  require(static_cast<bool>(joined), "Runtime join handle failed");
  return std::move(joined).value();
}

std::vector<std::byte> read_file(
    orchfs::async::Runtime& runtime,
    const std::shared_ptr<orchfs::async::KfsCoroutineCore>& core,
    std::size_t length) {
  std::vector<std::byte> bytes(length);
  auto read = run(runtime, core->read(kInode, 0, bytes));
  require(read && read.value() == length, "core read length mismatch");
  return bytes;
}

orchfs::async::Task<orchfs::async::Result<std::size_t>> heartbeat(
    std::atomic<bool>& stop) {
  std::size_t pulses = 0;
  while (!stop.load(std::memory_order_acquire)) {
    ++pulses;
    auto yielded = co_await orchfs::async::Runtime::yield();
    if (!yielded) {
      co_return orchfs::async::Result<std::size_t>::failure(yielded.error());
    }
  }
  co_return orchfs::async::Result<std::size_t>::success(pulses);
}

orchfs::async::Task<orchfs::async::Result<std::optional<
    orchfs::async::DirectoryReadResult>>>
cached_directory_read_on_worker(
    orchfs::async::Runtime& runtime,
    const std::shared_ptr<orchfs::async::KfsCoroutineCore>& core,
    std::size_t worker, std::uint64_t cursor,
    std::span<orchfs::async::DirectoryRecord> entries,
    std::atomic<std::size_t>& before,
    std::atomic<std::size_t>& after) {
  auto scheduled = co_await runtime.schedule_on(worker);
  if (!scheduled) {
    co_return orchfs::async::Result<std::optional<
        orchfs::async::DirectoryReadResult>>::failure(scheduled.error());
  }
  before.store(orchfs::async::Runtime::current_worker(),
               std::memory_order_release);
  auto result = co_await core->try_read_directory_cached(
      kInode, cursor, entries);
  after.store(orchfs::async::Runtime::current_worker(),
              std::memory_order_release);
  co_return result;
}

}  // namespace

struct orchfs_log_transaction {
  std::array<FileState, kFixtureFileCount> original;
  std::vector<PendingPmem> pmem_writes;
};

struct orchfs_migration_plan {
  std::array<std::byte, kBlockSize> data{};
  std::uint64_t device_offset{2 * kBlockSize};
  std::int64_t new_ssd_block{2};
  bool prepared{};
};

extern "C" int orchfs_log_transaction_create(
    orchfs_log_transaction** output) {
  if (output == nullptr) {
    return EINVAL;
  }
  try {
    auto transaction = std::make_unique<orchfs_log_transaction>();
    const auto states = fixture_states();
    for (std::size_t index = 0; index < states.size(); ++index) {
      transaction->original[index] = *states[index];
    }
    *output = transaction.release();
    transaction_create_count.fetch_add(1, std::memory_order_relaxed);
    return 0;
  } catch (const std::bad_alloc&) {
    return ENOMEM;
  }
}

extern "C" void orchfs_log_transaction_bind(
    orchfs_log_transaction* transaction) {
  require(transaction != nullptr && bound_transaction == nullptr,
          "invalid transaction bind");
  bound_transaction = transaction;
}

extern "C" void orchfs_log_transaction_unbind(
    orchfs_log_transaction* transaction) {
  require(transaction != nullptr && bound_transaction == transaction,
          "invalid transaction unbind");
  bound_transaction = nullptr;
}

extern "C" int orchfs_log_transaction_add_pmem(
    orchfs_log_transaction* transaction, std::int64_t offset,
    const void* source, std::int32_t length) {
  if (transaction == nullptr || offset < 0 || length < 0 ||
      (length != 0 && source == nullptr) ||
      static_cast<std::uint64_t>(offset) + static_cast<std::uint32_t>(length) >
          pmem.size()) {
    return EINVAL;
  }
  try {
    PendingPmem write;
    write.offset = offset;
    const auto* begin = static_cast<const std::byte*>(source);
    write.bytes.assign(begin, begin + length);
    transaction->pmem_writes.push_back(std::move(write));
    return 0;
  } catch (const std::bad_alloc&) {
    return ENOMEM;
  }
}

extern "C" int orchfs_log_transaction_commit(
    orchfs_log_transaction* transaction) {
  if (transaction == nullptr) {
    return EINVAL;
  }
  transaction_commit_count.fetch_add(1, std::memory_order_relaxed);
  last_commit_sequence.store(record_event(), std::memory_order_release);
  transaction_commit_entered.store(true, std::memory_order_release);
  transaction_commit_entered.notify_all();
  while (transaction_commit_paused.load(std::memory_order_acquire)) {
    transaction_commit_paused.wait(true, std::memory_order_acquire);
  }
  const int injected_error =
      transaction_commit_error.load(std::memory_order_acquire);
  if (injected_error != 0) {
    orchfs_log_transaction_abort(transaction);
    last_commit_finish_sequence.store(record_event(),
                                      std::memory_order_release);
    return injected_error;
  }
  for (const auto& write : transaction->pmem_writes) {
    std::copy(write.bytes.begin(), write.bytes.end(),
              pmem.begin() + write.offset);
  }
  delete transaction;
  last_commit_finish_sequence.store(record_event(),
                                    std::memory_order_release);
  return 0;
}

extern "C" int orchfs_log_transaction_is_empty(
    const orchfs_log_transaction* transaction) {
  if (transaction == nullptr || !transaction->pmem_writes.empty()) {
    return 0;
  }
  const auto states = fixture_states();
  for (std::size_t file = 0; file < states.size(); ++file) {
    const auto& before = transaction->original[file];
    const auto& after = *states[file];
    if (before.size != after.size ||
        before.blocks.size() != after.blocks.size()) {
      return 0;
    }
    for (std::size_t index = 0; index < after.blocks.size(); ++index) {
      if (before.blocks[index].type != after.blocks[index].type ||
          before.blocks[index].ssd_offset != after.blocks[index].ssd_offset ||
          before.blocks[index].nvm != after.blocks[index].nvm ||
          before.blocks[index].metadata != after.blocks[index].metadata) {
        return 0;
      }
    }
  }
  return 1;
}

extern "C" int orchfs_log_transaction_commit_group(
    orchfs_log_transaction** transactions, std::size_t count, int* errors) {
  if (count != 0 && (transactions == nullptr || errors == nullptr)) {
    return EINVAL;
  }
  for (std::size_t index = 0; index < count; ++index) {
    if (transactions[index] == nullptr) {
      return EINVAL;
    }
  }
  for (std::size_t index = 0; index < count; ++index) {
    errors[index] = orchfs_log_transaction_commit(transactions[index]);
  }
  return 0;
}

extern "C" void orchfs_log_transaction_abort(
    orchfs_log_transaction* transaction) {
  if (transaction == nullptr) {
    return;
  }
  if (bound_transaction == transaction) {
    bound_transaction = nullptr;
  }
  const auto states = fixture_states();
  for (std::size_t index = 0; index < states.size(); ++index) {
    *states[index] = std::move(transaction->original[index]);
  }
  transaction_abort_count.fetch_add(1, std::memory_order_relaxed);
  delete transaction;
}

extern "C" int orchfs_log_transaction_record_allocation(
    orchfs_log_transaction*, int, std::int64_t) {
  return 0;
}

extern "C" int orchfs_core_snapshot(
    std::int64_t inode, orchfs_core_inode* output) {
  inode_snapshot_count.fetch_add(1, std::memory_order_relaxed);
  const FileState* file = state_for(inode);
  if (file == nullptr || output == nullptr) {
    return ENOENT;
  }
  *output = {};
  output->inode = inode;
  output->size = file->size;
  output->index_root = 1;
  output->link_count = 1;
  output->mode = (file->type == ORCHFS_CORE_DIRECTORY ? S_IFDIR : S_IFREG) |
                 0644;
  output->type = file->type;
  return 0;
}

extern "C" int orchfs_core_query_block(
    std::int64_t inode, std::int64_t block, orchfs_core_block* output) {
  const FileState* file = state_for(inode);
  if (file == nullptr || block < 0 || output == nullptr ||
      static_cast<std::size_t>(block) >= file->blocks.size()) {
    return ENODATA;
  }
  block_query_count.fetch_add(1, std::memory_order_relaxed);
  copy_mapping(*file, static_cast<std::size_t>(block), output);
  return 0;
}

extern "C" int orchfs_core_prepare_write_blocks(
    std::int64_t inode, std::int64_t first, std::int64_t last,
    std::int64_t, orchfs_core_block* output) {
  FileState* file = state_for(inode);
  if (file == nullptr || first < 0 || last < first || output == nullptr) {
    return EINVAL;
  }
  if (fail_allocation.load(std::memory_order_acquire)) {
    return ENOSPC;
  }
  try {
    if (file->blocks.size() <= static_cast<std::size_t>(last)) {
      const auto old_size = file->blocks.size();
      file->blocks.resize(static_cast<std::size_t>(last) + 1);
      for (std::size_t block = old_size; block < file->blocks.size();
           ++block) {
        file->blocks[block] = virtual_block(block);
      }
    }
  } catch (const std::bad_alloc&) {
    return ENOMEM;
  }
  for (std::int64_t block = first; block <= last; ++block) {
    copy_mapping(*file, static_cast<std::size_t>(block),
                 output + block - first);
  }
  return 0;
}

extern "C" int orchfs_core_ensure_strata(
    std::int64_t inode, std::int64_t block, std::int64_t start,
    std::int64_t length, orchfs_core_block* output) {
  FileState* file = state_for(inode);
  if (file == nullptr || block < 0 || output == nullptr ||
      start < 0 || length <= 0 || start >= kBlockSize ||
      length > static_cast<std::int64_t>(kBlockSize) - start ||
      static_cast<std::size_t>(block) >= file->blocks.size()) {
    return EINVAL;
  }
  const std::size_t ordinal =
      strata_ensure_count.fetch_add(1, std::memory_order_acq_rel);
  if (ordinal ==
      strata_ensure_fail_ordinal.load(std::memory_order_acquire)) {
    return EIO;
  }
  auto& state = file->blocks[static_cast<std::size_t>(block)];
  if (state.type != ORCHFS_CORE_SSD_BLOCK &&
      state.type != ORCHFS_CORE_STRATA_BLOCK) {
    return EINVAL;
  }
  if (strata_ensure_leaves_ssd.load(std::memory_order_acquire) &&
      state.type == ORCHFS_CORE_SSD_BLOCK) {
    copy_mapping(*file, static_cast<std::size_t>(block), output);
    return 0;
  }
  state.type = ORCHFS_CORE_STRATA_BLOCK;
  const std::size_t first_page = static_cast<std::size_t>(start) / kPageSize;
  const std::size_t last_page =
      static_cast<std::size_t>(start + length - 1) / kPageSize;
  for (std::size_t page = first_page; page <= last_page; ++page) {
    if (state.nvm[page] >= 0) {
      continue;
    }
    state.nvm[page] = block * static_cast<std::int64_t>(kBlockSize) +
                      static_cast<std::int64_t>(page * kPageSize);
    state.metadata[page] = static_cast<std::int64_t>(
        kMetadataBase + static_cast<std::size_t>(block) * kPageCount * 128 +
        page * 128);
  }
  copy_mapping(*file, static_cast<std::size_t>(block), output);
  return 0;
}

extern "C" int orchfs_core_read_pmem(
    std::int64_t offset, void* destination, std::size_t length) {
  if (offset < 0 || (length != 0 && destination == nullptr) ||
      static_cast<std::uint64_t>(offset) + length > pmem.size()) {
    return EINVAL;
  }
  std::memcpy(destination, pmem.data() + offset, length);
  return 0;
}

extern "C" int orchfs_core_write_pmem(
    std::int64_t offset, const void* source, std::size_t length) {
  if (offset < 0 || (length != 0 && source == nullptr) ||
      static_cast<std::uint64_t>(offset) + length > pmem.size()) {
    return EINVAL;
  }
  std::memcpy(pmem.data() + offset, source, length);
  return 0;
}

extern "C" int orchfs_core_set_size(std::int64_t inode,
                                      std::uint64_t size) {
  FileState* file = state_for(inode);
  if (file == nullptr || size > INT64_MAX) {
    return EINVAL;
  }
  // Records the lane a size change runs on so a test can tell an operation
  // that crossed workers from one that happened to land on the inode owner.
  last_set_size_worker.store(orchfs::async::Runtime::current_worker(),
                             std::memory_order_release);
  file->size = static_cast<std::int64_t>(size);
  return 0;
}

extern "C" int orchfs_core_sync_inode(std::int64_t inode) {
  return state_for(inode) != nullptr ? 0 : ENOENT;
}

extern "C" int orchfs_core_persist_pmem() {
  last_persist_sequence.store(record_event(), std::memory_order_release);
  return 0;
}

extern "C" std::int64_t orchfs_core_root_inode(void) { return kInode; }

extern "C" int orchfs_core_create_inode(
    std::int32_t, std::uint32_t, orchfs_core_inode*) {
  return ENOTSUP;
}

extern "C" int orchfs_core_delete_inode(std::int64_t) { return ENOTSUP; }
extern "C" int orchfs_core_set_orphan(std::int64_t, int) { return ENOTSUP; }

extern "C" int submit_read_data_from_devs(
    void* destination, std::int64_t length, std::int64_t offset,
    orchfs_device_completion_fn completion, void* context) {
  const std::size_t ordinal =
      device_read_count.fetch_add(1, std::memory_order_acq_rel);
  if (ordinal == 0) {
    first_device_read_offset.store(offset, std::memory_order_release);
  }
  const int error = device_error.load(std::memory_order_acquire);
  if (error != 0) {
    return error;
  }
  if (ordinal >=
      device_fail_after_reads.load(std::memory_order_acquire)) {
    return EIO;
  }
  if (offset < 0 || length < 0 ||
      static_cast<std::uint64_t>(offset) +
              static_cast<std::uint64_t>(length) >
          device.size()) {
    return EINVAL;
  }
  if (device_read_deferred.load(std::memory_order_acquire)) {
    {
      std::lock_guard lock(deferred_read_mutex);
      deferred_reads.push_back(PendingRead{
          .destination = destination,
          .offset = offset,
          .length = length,
          .completion = completion,
          .context = context,
      });
    }
    deferred_read_count.fetch_add(1, std::memory_order_release);
    return 0;
  }
  std::memcpy(destination, device.data() + offset,
              static_cast<std::size_t>(length));
  completion(context, 0, static_cast<std::size_t>(length));
  return 0;
}

extern "C" int submit_write_data_to_devs(
    const void* source, std::int64_t length, std::int64_t offset,
    orchfs_device_completion_fn completion, void* context) {
  const int error = device_error.load(std::memory_order_acquire);
  if (error != 0) {
    return error;
  }
  const int injected_error =
      device_write_error.load(std::memory_order_acquire);
  if (injected_error != 0) {
    return injected_error;
  }
  if (offset < 0 || length < 0 ||
      static_cast<std::uint64_t>(offset) +
              static_cast<std::uint64_t>(length) >
          device.size()) {
    return EINVAL;
  }
  std::memcpy(device.data() + offset, source,
              static_cast<std::size_t>(length));
  device_write_count.fetch_add(1, std::memory_order_relaxed);
  device_write_bytes.fetch_add(static_cast<std::size_t>(length),
                               std::memory_order_relaxed);
  last_device_write_sequence.store(record_event(), std::memory_order_release);
  completion(context, 0, static_cast<std::size_t>(length));
  return 0;
}

extern "C" int submit_device_sync(
    orchfs_device_completion_fn completion, void* context) {
  const int error = device_error.load(std::memory_order_acquire);
  if (error != 0) {
    return error;
  }
  const int injected_error =
      device_flush_error.load(std::memory_order_acquire);
  if (injected_error != 0) {
    return injected_error;
  }
  device_flush_count.fetch_add(1, std::memory_order_relaxed);
  device_flush_count.notify_all();
  last_flush_sequence.store(record_event(), std::memory_order_release);
  completion(context, 0, 0);
  return 0;
}

extern "C" int orchfs_device_effective_write_durability() {
  return device_durability.load(std::memory_order_acquire);
}

extern "C" int orchfs_device_register_dma_region(void* address,
                                                 std::size_t length) {
  if (address == nullptr || length == 0) {
    return EINVAL;
  }
  // The SPDK seam this stands in for only accepts pinned huge pages, and a
  // transparent hugepage does not qualify because its physical backing can
  // move afterwards. Registering anything else is a fixture violation, not an
  // error the caller may absorb.
  require(pinned_hugepage_backed(address),
          "a DMA region was registered on memory that is not hugetlb backed");
  const int injected = dma_registration_error.load(std::memory_order_acquire);
  if (injected != 0) {
    return injected;
  }
  dma_registrations.fetch_add(1, std::memory_order_relaxed);
  return 0;
}

extern "C" int orchfs_device_unregister_dma_region(void* address,
                                                   std::size_t length) {
  if (address == nullptr || length == 0) {
    return EINVAL;
  }
  dma_registrations.fetch_sub(1, std::memory_order_relaxed);
  return 0;
}

extern "C" int orchfs_prepare_migration(orchfs_migration_plan** output) {
  if (output == nullptr) {
    return EINVAL;
  }
  *output = nullptr;
  if (!migration_candidate.exchange(false, std::memory_order_acq_rel)) {
    return EAGAIN;
  }
  *output = new (std::nothrow) orchfs_migration_plan;
  if (*output == nullptr) {
    migration_candidate.store(true, std::memory_order_release);
    return ENOMEM;
  }
  return 0;
}
extern "C" std::int64_t orchfs_migration_inode(
    const orchfs_migration_plan*) { return kInode; }
extern "C" std::uint64_t orchfs_migration_file_offset(
    const orchfs_migration_plan*) { return 0; }
extern "C" int orchfs_prepare_migration_io(orchfs_migration_plan* plan) {
  if (plan == nullptr || file_state.blocks.empty() ||
      file_state.blocks.front().type != ORCHFS_CORE_VIRTUAL_BLOCK) {
    return ESTALE;
  }
  std::copy_n(pmem.begin(), kBlockSize, plan->data.begin());
  plan->prepared = true;
  return 0;
}
extern "C" const void* orchfs_migration_data(
    const orchfs_migration_plan* plan) {
  return plan != nullptr ? plan->data.data() : nullptr;
}
extern "C" std::uint64_t orchfs_migration_length(
    const orchfs_migration_plan* plan) {
  return plan != nullptr ? kBlockSize : 0;
}
extern "C" std::uint64_t orchfs_migration_device_offset(
    const orchfs_migration_plan* plan) {
  return plan != nullptr ? plan->device_offset : 0;
}
extern "C" std::int64_t orchfs_migration_new_ssd_block(
    const orchfs_migration_plan* plan) {
  return plan != nullptr ? plan->new_ssd_block : -1;
}
extern "C" int orchfs_finish_migration(orchfs_migration_plan* plan,
                                         int error) {
  if (plan == nullptr) {
    return EINVAL;
  }
  if (error == 0 && plan->prepared) {
    require(device_durability.load(std::memory_order_acquire) !=
                    ORCHFS_DEVICE_DURABILITY_FLUSH ||
                device_flush_count.load(std::memory_order_acquire) != 0,
            "migration mapping was published before the device flush");
    file_state.blocks.front() = ssd_block(2);
  } else if (error != ESTALE) {
    migration_candidate.store(true, std::memory_order_release);
  }
  delete plan;
  return error;
}
extern "C" int orchfs_migration_has_pending(void) {
  return migration_candidate.load(std::memory_order_acquire) ? 1 : 0;
}

namespace {

constexpr std::size_t kCacheBlocks = 64;
constexpr std::size_t kCacheFixtureSize = 4 * kBlockSize;

std::shared_ptr<orchfs::async::KfsCoroutineCore> cached_core(
    orchfs::async::Runtime& runtime, std::size_t blocks) {
  auto result = orchfs::async::KfsCoroutineCore::create(
      runtime, orchfs::async::DurabilityMode::strict, blocks * kBlockSize);
  require(static_cast<bool>(result), "read-cache KFS core create failed");
  return std::move(result).value();
}

std::size_t device_reads() {
  return device_read_count.load(std::memory_order_acquire);
}

// Reset the four-block SSD fixture and open a cached core over it.
std::shared_ptr<orchfs::async::KfsCoroutineCore> cached_fixture_core(
    orchfs::async::Runtime& runtime) {
  reset_ssd(kCacheFixtureSize);
  return cached_core(runtime, kCacheBlocks);
}

// Read the whole fixture file so every block becomes resident in the shard,
// and report the bytes it held.
std::vector<std::byte> warm_fixture(
    orchfs::async::Runtime& runtime,
    const std::shared_ptr<orchfs::async::KfsCoroutineCore>& core,
    std::string_view message) {
  std::vector<std::byte> content(kCacheFixtureSize);
  auto warm_read = run(runtime, core->read(kInode, 0, content));
  require(warm_read && warm_read.value() == content.size(), message);
  return content;
}

void test_cache_disabled_read_path(orchfs::async::Runtime& runtime) {
  reset_ssd(kCacheFixtureSize);
  auto disabled_result = orchfs::async::KfsCoroutineCore::create(runtime);
  require(static_cast<bool>(disabled_result),
          "cache-disabled KFS core create failed");
  auto disabled_core = std::move(disabled_result).value();
  std::vector<std::byte> disabled(kBlockSize);
  reset_device_read_observation();
  auto first = run(runtime, disabled_core->read(kInode, 0, disabled));
  require(first && first.value() == disabled.size() &&
              std::equal(disabled.begin(), disabled.end(), device.begin()),
          "cache-disabled read returned the wrong bytes");
  const auto cold = device_reads();
  require(cold != 0, "cache-disabled read did not reach the device");
  auto second = run(runtime, disabled_core->read(kInode, 0, disabled));
  require(second && device_reads() == 2 * cold,
          "cache-disabled core retained a block in DRAM");
  require(disabled_core->attach_device_memory() &&
              dma_registrations.load(std::memory_order_acquire) == 0,
          "cache-disabled core registered a DMA region");
}

void test_read_cache_deferred_dma(orchfs::async::Runtime& runtime) {
  reset_ssd(kCacheFixtureSize);
  // The KFS opens its device seam after constructing the core, so the arena
  // has to register on the deferred attach rather than only at construction.
  // A host whose hugetlb pool cannot back the arena reports ENOTSUP and
  // registers nothing, because the device only accepts pinned huge pages.
  dma_registration_error.store(ENODEV, std::memory_order_release);
  auto late_core = cached_core(runtime, kCacheBlocks);
  require(dma_registrations.load(std::memory_order_acquire) == 0,
          "read cache arena registered before the device seam opened");
  dma_registration_error.store(0, std::memory_order_release);
  auto attached = late_core->attach_device_memory();
  const bool dma_capable = static_cast<bool>(attached);
  require(dma_capable || attached.error().value() == ENOTSUP,
          "read cache DMA attach failed for an unexpected reason");
  const std::size_t expected_regions = dma_capable ? 1 : 0;
  require(dma_registrations.load(std::memory_order_acquire) ==
              expected_regions,
          "deferred read cache DMA registration did not match the arena");
  require(static_cast<bool>(late_core->attach_device_memory()) ==
              dma_capable &&
          dma_registrations.load(std::memory_order_acquire) ==
              expected_regions,
          "deferred read cache DMA registration ran twice");
  require(late_core->detach_device_memory() &&
              dma_registrations.load(std::memory_order_acquire) == 0,
          "read cache DMA region survived its explicit detach");
  require(late_core->detach_device_memory() &&
              dma_registrations.load(std::memory_order_acquire) == 0,
          "read cache DMA detach ran twice");
  std::vector<std::byte> bytes(kBlockSize);
  auto read = run(runtime, late_core->read(kInode, 0, bytes));
  require(read && read.value() == bytes.size() &&
              std::equal(bytes.begin(), bytes.end(), device.begin()),
          "read from a late-registered cache arena returned wrong bytes");
}

void test_read_cache_reported_capacity(orchfs::async::Runtime& runtime) {
  // A power-of-two set count rounds the budget down, so the capacity that
  // was actually reserved is reported instead of silently discarded.
  const std::size_t workers = runtime.worker_count();
  auto exact_core = cached_core(runtime, kCacheBlocks);
  require(exact_core->read_cache_bytes() == kCacheBlocks * kBlockSize,
          "an exactly divisible read cache budget was not reserved whole");
  const std::size_t awkward = 15 * workers;
  auto trimmed_core = cached_core(runtime, awkward);
  require(trimmed_core->read_cache_bytes() <= awkward * kBlockSize &&
              4 * trimmed_core->read_cache_bytes() >=
                  3 * awkward * kBlockSize,
          "a non-power-of-two read cache budget lost most of the arena");
  auto disabled_result = orchfs::async::KfsCoroutineCore::create(runtime);
  require(disabled_result && disabled_result.value()->read_cache_bytes() == 0,
          "a disabled read cache reported a capacity");
  auto oversized = orchfs::async::KfsCoroutineCore::create(
      runtime, orchfs::async::DurabilityMode::strict,
      std::numeric_limits<std::size_t>::max() / 2);
  require(!oversized,
          "a read cache budget larger than the machine's RAM was accepted");
}

void test_cached_mixed_tier_reads(orchfs::async::Runtime& runtime) {
  reset_ssd(3 * kBlockSize);
  file_state.blocks[1] = virtual_block(1);
  for (std::size_t index = 0; index < kBlockSize; ++index) {
    pmem[kBlockSize + index] = static_cast<std::byte>((index * 7 + 3) % 251);
  }
  std::vector<std::byte> expected(3 * kBlockSize);
  std::copy_n(device.begin(), expected.size(), expected.begin());
  std::copy_n(pmem.begin() + kBlockSize, kBlockSize,
              expected.begin() + kBlockSize);

  auto mixed_core = cached_core(runtime, kCacheBlocks);
  std::vector<std::byte> mixed(3 * kBlockSize);
  reset_device_read_observation();
  auto cold = run(runtime, mixed_core->read(kInode, 0, mixed));
  require(cold && cold.value() == mixed.size() && mixed == expected,
          "cold read across the PMEM/SSD boundary returned wrong bytes");
  require(device_reads() != 0,
          "cold read across the PMEM/SSD boundary skipped the device");
  reset_device_read_observation();
  std::fill(mixed.begin(), mixed.end(), std::byte{});
  auto warm = run(runtime, mixed_core->read(kInode, 0, mixed));
  require(warm && warm.value() == mixed.size() && mixed == expected,
          "warm read across the PMEM/SSD boundary returned wrong bytes");
  require(device_reads() == 0,
          "warm read across the PMEM/SSD boundary reissued device I/O");

  std::vector<std::byte> unaligned(100);
  auto unaligned_read = run(runtime, mixed_core->read(kInode, 5, unaligned));
  require(unaligned_read && unaligned_read.value() == unaligned.size() &&
              std::equal(unaligned.begin(), unaligned.end(),
                         expected.begin() + 5),
          "unaligned cached read returned the wrong bytes");
  std::vector<std::byte> spanning(kBlockSize);
  auto spanning_read = run(
      runtime, mixed_core->read(kInode, kBlockSize - 16, spanning));
  require(spanning_read && spanning_read.value() == spanning.size() &&
              std::equal(spanning.begin(), spanning.end(),
                         expected.begin() + kBlockSize - 16),
          "cached read spanning a tier boundary returned the wrong bytes");
  std::vector<std::byte> tail(100);
  auto short_read = run(
      runtime, mixed_core->read(kInode, 3 * kBlockSize - 10, tail));
  require(short_read && short_read.value() == 10 &&
              std::equal(tail.begin(), tail.begin() + 10,
                         expected.end() - 10),
          "cached read at EOF did not report a short read");
  auto empty_read = run(runtime, mixed_core->read(kInode, 3 * kBlockSize,
                                                   tail));
  require(empty_read && empty_read.value() == 0,
          "cached read past EOF returned data");
  require(device_reads() == 0,
          "cached partial reads reissued device I/O");
}

void test_cached_full_block_overwrite(orchfs::async::Runtime& runtime) {
  auto overwrite_core = cached_fixture_core(runtime);
  (void)warm_fixture(runtime, overwrite_core,
                     "full-block overwrite fixture read failed");
  std::vector<std::byte> replacement(kBlockSize, std::byte{0x5c});
  auto written = run(
      runtime, overwrite_core->write(kInode, kBlockSize, replacement, false));
  require(written && written.value().bytes == replacement.size(),
          "full-block overwrite failed");
  reset_device_read_observation();
  std::vector<std::byte> after(kBlockSize);
  auto after_read = run(
      runtime, overwrite_core->read(kInode, kBlockSize, after));
  require(after_read && after == replacement,
          "full-block overwrite left a stale cached block");
  require(device_reads() == 0,
          "full-block overwrite dropped its cached block instead of "
          "refreshing it");
}

void test_cached_partial_write(orchfs::async::Runtime& runtime) {
  auto partial_core = cached_fixture_core(runtime);
  auto expected = warm_fixture(runtime, partial_core,
                               "partial write fixture read failed");
  std::vector<std::byte> patch(100, std::byte{0x2d});
  auto written = run(runtime, partial_core->write(kInode, 5, patch, false));
  require(written && written.value().bytes == patch.size(),
          "partial STRATA write failed");
  std::copy(patch.begin(), patch.end(), expected.begin() + 5);
  reset_device_read_observation();
  std::vector<std::byte> after(4 * kBlockSize);
  auto after_read = run(runtime, partial_core->read(kInode, 0, after));
  require(after_read && after == expected,
          "partial write left a stale cached block");
  require(device_reads() != 0,
          "partial write did not invalidate its cached block");
}

void test_cached_merge_page(orchfs::async::Runtime& runtime) {
  auto merge_core = cached_fixture_core(runtime);
  for (std::size_t segment = 0; segment < 12; ++segment) {
    std::array<std::byte, 1> byte{static_cast<std::byte>(0x70 + segment)};
    auto segment_write = run(runtime, merge_core->write(kInode, 1, byte,
                                                        false));
    require(static_cast<bool>(segment_write),
            "cached STRATA saturation setup write failed");
  }
  std::int16_t segment_count{};
  std::memcpy(&segment_count,
              pmem.data() + file_state.blocks[0].metadata[0],
              sizeof(segment_count));
  require(segment_count == 12,
          "cached STRATA saturation setup did not fill the segment table");
  auto expected = warm_fixture(runtime, merge_core,
                               "MergePage fixture read failed");
  std::vector<std::byte> source(kBlockSize + 1, std::byte{0x7e});
  auto written = run(runtime, merge_core->write(kInode, 1, source, false));
  require(written && written.value().bytes == source.size(),
          "MergePage write failed");
  std::memcpy(&segment_count,
              pmem.data() + file_state.blocks[0].metadata[0],
              sizeof(segment_count));
  require(segment_count == 1,
          "cached MergePage did not reset the saturated segment table");
  std::copy(source.begin(), source.end(), expected.begin() + 1);
  std::vector<std::byte> after(4 * kBlockSize);
  auto after_read = run(runtime, merge_core->read(kInode, 0, after));
  require(after_read && after == expected,
          "MergePage left a stale cached block");
}

void test_cached_uncertain_mapping_retirement(orchfs::async::Runtime& runtime) {
  // A large unaligned overwrite leaves the mapping uncertain, which is the
  // retirement an unlink, a rename replacement, and an orphan release also
  // take; blocks outside the written range must not survive it.
  auto retire_core = cached_fixture_core(runtime);
  (void)warm_fixture(runtime, retire_core, "retirement fixture read failed");
  std::vector<std::byte> source(2 * kBlockSize, std::byte{0x11});
  auto written = run(runtime, retire_core->write(kInode, 1, source, false));
  require(written && written.value().bytes == source.size(),
          "retirement fixture write failed");
  reset_device_read_observation();
  std::vector<std::byte> untouched(kBlockSize);
  auto untouched_read = run(
      runtime, retire_core->read(kInode, 3 * kBlockSize, untouched));
  require(untouched_read && untouched_read.value() == untouched.size() &&
              std::equal(untouched.begin(), untouched.end(),
                         device.begin() + 3 * kBlockSize),
          "retired block did not refill from the device");
  require(device_reads() != 0,
          "an uncertain mapping kept cached blocks outside the write");
}

void test_cached_truncate(orchfs::async::Runtime& runtime) {
  auto truncate_core = cached_fixture_core(runtime);
  (void)warm_fixture(runtime, truncate_core, "truncate fixture read failed");
  auto shrunk = run(runtime, truncate_core->truncate(kInode, kBlockSize));
  require(static_cast<bool>(shrunk), "truncate shrink failed");
  auto regrown = run(runtime, truncate_core->truncate(kInode,
                                                      4 * kBlockSize));
  require(static_cast<bool>(regrown), "truncate grow failed");
  std::vector<std::byte> regrown_bytes(3 * kBlockSize);
  auto regrown_read = run(
      runtime, truncate_core->read(kInode, kBlockSize, regrown_bytes));
  require(regrown_read && regrown_read.value() == regrown_bytes.size() &&
              std::all_of(regrown_bytes.begin(), regrown_bytes.end(),
                          [](std::byte value) {
                            return value == std::byte{};
                          }),
          "truncate grow served bytes from before the shrink");
  reset_device_read_observation();
  std::vector<std::byte> head(kBlockSize);
  auto head_read = run(runtime, truncate_core->read(kInode, 0, head));
  require(head_read && std::equal(head.begin(), head.end(), device.begin()),
          "truncated file refilled block zero with the wrong bytes");
  require(device_reads() != 0,
          "truncate kept the cached blocks of its inode");
}

void test_cached_migration(orchfs::async::Runtime& runtime) {
  reset_ssd(kBlockSize);
  auto migrate_core = cached_core(runtime, kCacheBlocks);
  std::vector<std::byte> before(kBlockSize);
  auto before_read = run(runtime, migrate_core->read(kInode, 0, before));
  require(before_read &&
              std::equal(before.begin(), before.end(), device.begin()),
          "migration fixture read failed");
  file_state.blocks[0] = virtual_block(0);
  for (std::size_t index = 0; index < kBlockSize; ++index) {
    pmem[index] = static_cast<std::byte>((index * 13 + 91) % 241);
  }
  migration_candidate.store(true, std::memory_order_release);
  auto migrated = run(runtime, migrate_core->migrate(1));
  require(static_cast<bool>(migrated), "cached migration failed");
  require(file_state.blocks[0].type == ORCHFS_CORE_SSD_BLOCK &&
              file_state.blocks[0].ssd_offset ==
                  static_cast<std::int64_t>(2 * kBlockSize),
          "cached migration did not remap the block");
  std::vector<std::byte> after(kBlockSize);
  auto after_read = run(runtime, migrate_core->read(kInode, 0, after));
  require(after_read &&
              std::equal(after.begin(), after.end(), pmem.begin()),
          "migration left a stale cached block");
}

void test_read_cache_eviction(orchfs::async::Runtime& runtime) {
  reset_ssd(8 * kBlockSize);
  // Four slots per worker against an eight-block working set.
  auto evict_core = cached_core(runtime, 8);
  std::vector<std::byte> block_bytes(kBlockSize);
  reset_device_read_observation();
  for (std::size_t block = 0; block < 4; ++block) {
    auto read = run(
        runtime, evict_core->read(kInode, block * kBlockSize, block_bytes));
    require(read && std::equal(block_bytes.begin(), block_bytes.end(),
                               device.begin() + block * kBlockSize),
            "eviction fixture read returned the wrong bytes");
  }
  const auto cold = device_reads();
  require(cold == 4, "eviction fixture did not issue one read per block");
  auto resident = run(runtime, evict_core->read(kInode, 0, block_bytes));
  require(resident && device_reads() == cold,
          "a resident block was refetched from the device");
  for (std::size_t block = 4; block < 8; ++block) {
    auto read = run(
        runtime, evict_core->read(kInode, block * kBlockSize, block_bytes));
    require(static_cast<bool>(read), "eviction fixture refill read failed");
  }
  const auto filled = device_reads();
  auto evicted = run(runtime, evict_core->read(kInode, 0, block_bytes));
  require(evicted && device_reads() == filled + 1 &&
              std::equal(block_bytes.begin(), block_bytes.end(),
                         device.begin()),
          "a working set larger than the capacity did not evict");
}

void test_cached_failed_commit(orchfs::async::Runtime& runtime) {
  // A commit that fails after the device writes landed leaves content the
  // cache no longer mirrors, so the failing write has to retire it too.
  auto failed_core = cached_fixture_core(runtime);
  (void)warm_fixture(runtime, failed_core, "failed write fixture read failed");
  std::vector<std::byte> source(2 * kBlockSize, std::byte{0x11});
  transaction_commit_error.store(EIO, std::memory_order_release);
  auto written = run(runtime, failed_core->write(kInode, 1, source, false));
  require(!written && written.error().value() == EIO,
          "failed write fixture did not report its commit failure");
  transaction_commit_error.store(0, std::memory_order_release);
  std::vector<std::byte> after(kBlockSize);
  auto after_read = run(runtime, failed_core->read(kInode, kBlockSize, after));
  require(after_read && after_read.value() == after.size() &&
              std::equal(after.begin(), after.end(),
                         device.begin() + kBlockSize),
          "a failed write left a cached block the device no longer holds");
}

void test_read_cache_concurrent_fills(orchfs::async::Runtime& runtime) {
  reset_ssd(8 * kBlockSize);
  // Five concurrent fills against a four-way single set: the fifth finds no
  // free way and must not take a buffer another fill still writes into.
  constexpr std::size_t kConcurrent = 5;
  auto contention_core = cached_core(runtime, 8);
  std::array<std::vector<std::byte>, kConcurrent> buffers;
  std::vector<orchfs::async::JoinHandle<
      orchfs::async::Result<std::size_t>>> handles;
  device_read_deferred.store(true, std::memory_order_release);
  for (std::size_t block = 0; block < kConcurrent; ++block) {
    buffers[block].assign(kBlockSize, std::byte{});
    auto issued = runtime.submit(
        contention_core->read(kInode, block * kBlockSize, buffers[block]));
    require(static_cast<bool>(issued),
            "concurrent fill fixture read was not submitted");
    handles.push_back(std::move(issued).value());
  }
  await_deferred_reads(kConcurrent);
  complete_deferred_reads();
  for (std::size_t block = 0; block < kConcurrent; ++block) {
    auto joined = std::move(handles[block]).join();
    require(joined && joined.value() &&
                joined.value().value() == kBlockSize &&
                std::equal(buffers[block].begin(), buffers[block].end(),
                           device.begin() + block * kBlockSize),
            "concurrent fills shared one cache slot");
  }
}

void test_cross_worker_retirement(orchfs::async::Runtime& runtime) {
  reset_namespace_fixture(2);
  // The shared epoch only matters when the worker that retires an inode is
  // not the worker whose shard holds its blocks. A namespace operation runs
  // under the parent's locks, so it reaches a file the acting lane owns no
  // shard entry for.
  constexpr std::size_t kNamespaceBlocks = 2;
  constexpr std::size_t kNamespaceBytes = kNamespaceBlocks * kBlockSize;
  const std::size_t root_owner = runtime.owner_for(kInode);
  const std::size_t peer_owner = runtime.owner_for(kPeerInode);
  require(peer_owner != root_owner,
          "the namespace fixture placed the peer on the root's worker");
  require(runtime.owner_for(kSiblingInode) == root_owner,
          "the namespace fixture placed the sibling off the root's worker");

  auto cross_core = cached_core(runtime, kCacheBlocks);
  std::vector<std::byte> peer_bytes(kNamespaceBytes);
  std::vector<std::byte> sibling_bytes(kNamespaceBytes);
  auto peer_cold = run(runtime, cross_core->read(kPeerInode, 0, peer_bytes));
  require(peer_cold && peer_cold.value() == peer_bytes.size() &&
              std::equal(peer_bytes.begin(), peer_bytes.end(),
                         device.begin() + kPeerDeviceBase),
          "cross-worker fixture peer read returned the wrong bytes");
  auto sibling_cold = run(
      runtime, cross_core->read(kSiblingInode, 0, sibling_bytes));
  require(sibling_cold && sibling_cold.value() == sibling_bytes.size() &&
              std::equal(sibling_bytes.begin(), sibling_bytes.end(),
                         device.begin() + kSiblingDeviceBase),
          "cross-worker fixture sibling read returned the wrong bytes");

  std::vector<std::byte> warm(kNamespaceBytes);
  reset_device_read_observation();
  auto peer_warm = run(runtime, cross_core->read(kPeerInode, 0, warm));
  require(peer_warm && warm == peer_bytes && device_reads() == 0,
          "cross-worker fixture peer blocks were not cached");
  auto sibling_warm = run(runtime, cross_core->read(kSiblingInode, 0, warm));
  require(sibling_warm && warm == sibling_bytes && device_reads() == 0,
          "cross-worker fixture sibling blocks were not cached");

  last_set_size_worker.store(std::numeric_limits<std::size_t>::max(),
                             std::memory_order_release);
  auto truncated = run(
      runtime, cross_core->open("/peer", O_RDWR | O_TRUNC, 0));
  require(static_cast<bool>(truncated),
          "O_TRUNC open of the cross-worker peer failed");
  const std::size_t truncate_worker =
      last_set_size_worker.load(std::memory_order_acquire);
  require(truncate_worker < runtime.worker_count() &&
              truncate_worker != peer_owner,
          "the O_TRUNC ran on the worker holding the peer's cached blocks");

  // Restoring the pre-truncate geometry over different device content makes
  // a surviving cached block visible as wrong bytes, not only as a hit.
  peer_state.size = static_cast<std::int64_t>(kNamespaceBytes);
  fill_device_region(kPeerDeviceBase, kNamespaceBytes, 3);
  reset_device_read_observation();
  std::vector<std::byte> retired(kNamespaceBytes);
  auto peer_after = run(runtime, cross_core->read(kPeerInode, 0, retired));
  require(peer_after && peer_after.value() == retired.size() &&
              std::equal(retired.begin(), retired.end(),
                         device.begin() + kPeerDeviceBase),
          "a namespace mutation on another worker left a stale cached block");
  require(device_reads() != 0,
          "the retired peer blocks were still served from the cache");

  reset_device_read_observation();
  auto sibling_after = run(
      runtime, cross_core->read(kSiblingInode, 0, warm));
  require(sibling_after && warm == sibling_bytes && device_reads() == 0,
          "retiring one inode dropped another inode's cached blocks");
  namespace_fixture_active = false;
}

}  // namespace

int main() {
  auto posix_mode = orchfs::async::parse_durability_mode("posix");
  auto strict_mode = orchfs::async::parse_durability_mode("strict");
  require(posix_mode &&
              posix_mode.value() == orchfs::async::DurabilityMode::posix &&
              strict_mode && strict_mode.value() ==
                  orchfs::async::DurabilityMode::strict,
          "durability configuration rejected a supported value");
  for (const std::string_view invalid : {"", "POSIX", " strict", "writeback"}) {
    auto parsed = orchfs::async::parse_durability_mode(invalid);
    require(!parsed && parsed.error().value() == EINVAL,
            "durability configuration accepted an invalid value");
  }

  orchfs::async::RuntimeOptions options;
  options.worker_count = 2;
  auto created = orchfs::async::Runtime::create(std::move(options));
  require(static_cast<bool>(created), "Runtime create failed");
  auto runtime = std::move(created).value();
  auto core_result = orchfs::async::KfsCoroutineCore::create(
      *runtime, orchfs::async::DurabilityMode::strict);
  require(static_cast<bool>(core_result), "KFS core create failed");
  auto core = std::move(core_result).value();
  require(core->write_is_durable_on_completion(),
          "strict durability capability was not published");

  const std::string embedded_nul_path{"/bad\0name", 9};
  auto embedded_nul_stat = run(*runtime, core->stat(embedded_nul_path));
  require(!embedded_nul_stat && embedded_nul_stat.error().value() == EINVAL,
          "embedded-NUL path reached the namespace cache");

  constexpr std::array<std::size_t, 10> boundaries{
      1, 511, 512, 513, 4095, 4096, 4097, 32767, 32768, 32769};
  constexpr std::size_t file_size = 4 * kBlockSize;
  for (const auto boundary : boundaries) {
    reset_ssd(file_size);
    std::vector<std::byte> expected(file_size);
    std::copy_n(device.begin(), file_size, expected.begin());
    std::vector<std::byte> source(boundary);
    for (std::size_t i = 0; i < source.size(); ++i) {
      source[i] = static_cast<std::byte>((i * 29 + boundary) % 253);
    }
    auto written = run(*runtime, core->write(kInode, boundary, source, false));
    require(written && written.value().bytes == boundary &&
                written.value().offset == boundary,
            "boundary write failed");
    std::copy(source.begin(), source.end(), expected.begin() + boundary);
    require(read_file(*runtime, core, file_size) == expected,
            "unaligned RMW changed protected bytes");
  }

  reset_ssd(file_size);
  std::vector<std::byte> large_expected(
      device.begin(), device.begin() + file_size);
  std::vector<std::byte> large_partial(2 * kBlockSize, std::byte{0x63});
  auto large_partial_write = run(
      *runtime, core->write(kInode, 1, large_partial, false));
  require(large_partial_write &&
              large_partial_write.value().bytes == large_partial.size(),
          "64 KiB SSD boundary overwrite failed");
  require(strata_ensure_count.load(std::memory_order_acquire) == 2,
          "64 KiB SSD boundary overwrite did not ensure both endpoints");
  require(device_read_count.load(std::memory_order_acquire) == 0,
          "64 KiB SSD boundary overwrite retained a boundary read");
  require(device_write_bytes.load(std::memory_order_acquire) == 61440,
          "64 KiB SSD boundary overwrite wrote the wrong device byte count");
  require(transaction_create_count.load(std::memory_order_acquire) == 1 &&
              transaction_commit_count.load(std::memory_order_acquire) == 1 &&
              transaction_abort_count.load(std::memory_order_acquire) == 0,
          "64 KiB SSD boundary overwrite used the wrong transaction path");
  require(allocated_strata_pages() == 9 &&
              file_state.blocks[0].type == ORCHFS_CORE_STRATA_BLOCK &&
              file_state.blocks[1].type == ORCHFS_CORE_SSD_BLOCK &&
              file_state.blocks[2].type == ORCHFS_CORE_STRATA_BLOCK,
          "64 KiB SSD boundary overwrite produced the wrong mappings");
  std::copy(large_partial.begin(), large_partial.end(),
            large_expected.begin() + 1);
  require(read_file(*runtime, core, file_size) == large_expected,
          "64 KiB SSD boundary overwrite changed protected bytes");

  reset_ssd(file_size);
  std::vector<std::byte> head_source(
      2 * kBlockSize - 1, std::byte{0x25});
  auto head_write = run(
      *runtime, core->write(kInode, 1, head_source, false));
  require(head_write &&
              strata_ensure_count.load(std::memory_order_acquire) == 1 &&
              device_read_count.load(std::memory_order_acquire) == 0 &&
              file_state.blocks[0].type == ORCHFS_CORE_STRATA_BLOCK &&
              file_state.blocks[1].type == ORCHFS_CORE_SSD_BLOCK,
          "head-only overwrite converted the wrong SSD blocks");

  reset_ssd(file_size);
  std::vector<std::byte> tail_source(
      kBlockSize + 1, std::byte{0x37});
  auto tail_write = run(
      *runtime, core->write(kInode, 0, tail_source, false));
  require(tail_write &&
              strata_ensure_count.load(std::memory_order_acquire) == 1 &&
              device_read_count.load(std::memory_order_acquire) == 0 &&
              file_state.blocks[0].type == ORCHFS_CORE_SSD_BLOCK &&
              file_state.blocks[1].type == ORCHFS_CORE_STRATA_BLOCK,
          "tail-only overwrite converted the wrong SSD blocks");

  constexpr std::size_t pipelined_file_size = 16 * kBlockSize;
  reset_ssd(pipelined_file_size);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  std::vector<std::byte> pipelined_expected(
      device.begin(), device.begin() + pipelined_file_size);
  std::vector<std::byte> pipelined_source(
      10 * kBlockSize + 1, std::byte{0x2d});
  auto pipelined_write = run(
      *runtime, core->write(kInode, 1, pipelined_source, false));
  require(pipelined_write &&
              pipelined_write.value().bytes == pipelined_source.size(),
          "multi-block SSD boundary overwrite failed");
  require(strata_ensure_count.load(std::memory_order_acquire) == 2 &&
              device_read_count.load(std::memory_order_acquire) == 0 &&
              device_write_bytes.load(std::memory_order_acquire) ==
                  7 * kPageSize + 9 * kBlockSize &&
              device_flush_count.load(std::memory_order_acquire) == 1 &&
              file_state.blocks[0].type == ORCHFS_CORE_STRATA_BLOCK &&
              file_state.blocks[10].type == ORCHFS_CORE_STRATA_BLOCK,
          "multi-block overwrite did not isolate and flush its boundaries");
  for (std::size_t block = 1; block < 10; ++block) {
    require(file_state.blocks[block].type == ORCHFS_CORE_SSD_BLOCK,
            "multi-block overwrite converted an aligned interior block");
  }
  require(last_device_write_sequence.load(std::memory_order_acquire) <
                  last_flush_sequence.load(std::memory_order_acquire) &&
              last_flush_sequence.load(std::memory_order_acquire) <
                  last_persist_sequence.load(std::memory_order_acquire) &&
              last_persist_sequence.load(std::memory_order_acquire) <
                  last_commit_sequence.load(std::memory_order_acquire),
          "write, flush, persist, and commit ordering changed");
  std::copy(pipelined_source.begin(), pipelined_source.end(),
            pipelined_expected.begin() + 1);
  require(read_file(*runtime, core, pipelined_file_size) ==
              pipelined_expected,
          "multi-block SSD boundary overwrite changed protected bytes");

  reset_ssd(file_size);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  std::vector<std::byte> overlay_source(
      kBlockSize + 1, std::byte{0x4b});
  auto overlay_write = run(
      *runtime,
      core->write(kInode, kBlockSize / 2, overlay_source, false));
  require(overlay_write &&
              strata_ensure_count.load(std::memory_order_acquire) == 2 &&
              device_write_count.load(std::memory_order_acquire) == 0 &&
              device_flush_count.load(std::memory_order_acquire) == 0 &&
              allocated_strata_pages() == 9,
          "pure STRATA overlay issued device I/O or allocated wrong pages");
  const auto plateau_pages = allocated_strata_pages();
  reset_path_observation();
  for (std::size_t repeat = 0; repeat < 3; ++repeat) {
    auto repeated = run(
        *runtime,
        core->write(kInode, kBlockSize / 2, overlay_source, false));
    require(static_cast<bool>(repeated),
            "repeated STRATA overlay write failed");
  }
  require(allocated_strata_pages() == plateau_pages &&
              strata_ensure_count.load(std::memory_order_acquire) == 6,
          "repeated STRATA writes did not plateau page allocation");

  for (const std::size_t length : {std::size_t{1024}, kPageSize}) {
    constexpr std::size_t exact_offset = 2854777;
    reset_ssd(4 * 1024 * 1024);
    std::vector<std::byte> source(length);
    for (std::size_t index = 0; index < source.size(); ++index) {
      source[index] = static_cast<std::byte>((index * 47 + length) % 251);
    }
    auto written = run(
        *runtime, core->write(kInode, exact_offset, source, false));
    require(written && written.value().bytes == source.size(),
            "Fig.19 exact-offset write failed");
    std::vector<std::byte> readback(source.size());
    auto read = run(*runtime, core->read(kInode, exact_offset, readback));
    require(read && read.value() == source.size() && readback == source,
            "Fig.19 exact-offset readback mismatch");
  }

  reset_ssd(kBlockSize);
  std::array<std::byte, 1> first_strata_byte{std::byte{0x31}};
  auto first_strata = run(
      *runtime, core->write(kInode, 1, first_strata_byte, false));
  require(first_strata && strata_ensure_count.load(std::memory_order_acquire) == 1,
          "initial SSD-to-STRATA conversion failed");
  std::array<std::byte, 1> later_strata_byte{std::byte{0x72}};
  auto later_strata = run(
      *runtime,
      core->write(kInode, 2 * kPageSize + 7, later_strata_byte, false));
  require(later_strata &&
              strata_ensure_count.load(std::memory_order_acquire) == 2 &&
              file_state.blocks.front().nvm[2] >= 0,
          "existing STRATA block did not allocate a newly touched page");
  const auto existing_strata_readback = read_file(*runtime, core, kBlockSize);
  require(existing_strata_readback[1] == first_strata_byte.front() &&
              existing_strata_readback[2 * kPageSize + 7] ==
                  later_strata_byte.front(),
          "existing STRATA overlay lost old or newly allocated page data");

  reset_ssd(kBlockSize);
  std::vector<std::byte> five_pages(5 * kPageSize, std::byte{0x45});
  const std::vector<std::byte> device_before_five = device;
  auto five_written = run(
      *runtime, core->write(kInode, kPageSize, five_pages, false));
  require(five_written &&
              std::equal(device.begin() + kPageSize,
                         device.begin() + 6 * kPageSize,
                         device_before_five.begin() + kPageSize),
          "five complete STRATA pages bypassed the NVM threshold");
  std::vector<std::byte> five_readback(five_pages.size());
  auto five_read = run(
      *runtime, core->read(kInode, kPageSize, five_readback));
  require(five_read && five_readback == five_pages,
          "five-page NVM STRATA write was not readable");

  reset_ssd(kBlockSize);
  std::vector<std::byte> six_pages(6 * kPageSize, std::byte{0x6a});
  auto six_written = run(
      *runtime, core->write(kInode, kPageSize, six_pages, false));
  require(six_written &&
              std::equal(six_pages.begin(), six_pages.end(),
                         device.begin() + kPageSize),
          "six complete STRATA pages did not use the SSD threshold");

  reset_ssd(pipelined_file_size);
  for (std::size_t segment = 0; segment < 12; ++segment) {
    std::array<std::byte, 1> byte{
        static_cast<std::byte>(0x70 + segment)};
    auto segment_write = run(
        *runtime, core->write(kInode, 1, byte, false));
    require(static_cast<bool>(segment_write),
            "STRATA saturation setup write failed");
  }
  std::int16_t segment_count{};
  std::memcpy(&segment_count,
              pmem.data() + file_state.blocks[0].metadata[0],
              sizeof(segment_count));
  require(segment_count == 12,
          "STRATA saturation setup did not fill the segment table");
  reset_path_observation();
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  std::vector<std::byte> saturated_source(
      10 * kBlockSize + 1, std::byte{0x7e});
  auto saturated_write = run(
      *runtime, core->write(kInode, 1, saturated_source, false));
  require(saturated_write &&
              strata_ensure_count.load(std::memory_order_acquire) == 2 &&
              device_read_count.load(std::memory_order_acquire) == 1 &&
              device_write_bytes.load(std::memory_order_acquire) ==
                  10 * kBlockSize &&
              device_flush_count.load(std::memory_order_acquire) == 1,
          "saturated STRATA page did not retain the MergePage pipeline");
  std::memcpy(&segment_count,
              pmem.data() + file_state.blocks[0].metadata[0],
              sizeof(segment_count));
  require(segment_count == 1,
          "MergePage did not reset the saturated segment table");
  std::vector<std::byte> saturated_readback(saturated_source.size());
  auto saturated_read = run(
      *runtime, core->read(kInode, 1, saturated_readback));
  require(saturated_read && saturated_readback == saturated_source,
          "saturated STRATA MergePage readback differed");

  reset_virtual(16);
  std::array<std::byte, 3> beyond{std::byte{'x'}, std::byte{'y'},
                                  std::byte{'z'}};
  auto sparse = run(*runtime, core->write(kInode, 17, beyond, false));
  require(sparse && sparse.value().bytes == 0 && file_state.size == 16,
          "pwrite beyond EOF created a sparse hole");
  auto at_eof = run(*runtime, core->write(kInode, 16, beyond, false));
  require(at_eof && at_eof.value().bytes == beyond.size() &&
              file_state.size == 19,
          "write at EOF did not extend the file");

  reset_virtual(1);
  pmem[0] = std::byte{'A'};
  constexpr std::size_t append_count = 64;
  constexpr std::size_t record_size = 17;
  std::array<std::array<std::byte, record_size>, append_count> records{};
  std::vector<orchfs::async::JoinHandle<
      orchfs::async::Result<orchfs::async::WriteResult>>> appends;
  appends.reserve(append_count);
  for (std::size_t record = 0; record < append_count; ++record) {
    std::fill(records[record].begin(), records[record].end(),
              static_cast<std::byte>(record + 1));
    auto submitted = runtime->submit(
        core->write(kInode, 0, records[record], true));
    require(static_cast<bool>(submitted), "append submit failed");
    appends.push_back(std::move(submitted).value());
  }
  std::vector<std::uint64_t> offsets;
  offsets.reserve(append_count);
  for (auto& append : appends) {
    auto joined = std::move(append).join();
    require(static_cast<bool>(joined) && joined.value(),
            "concurrent append failed");
    offsets.push_back(joined.value().value().offset);
  }
  std::sort(offsets.begin(), offsets.end());
  for (std::size_t i = 0; i < offsets.size(); ++i) {
    require(offsets[i] == 1 + i * record_size,
            "append ranges overlapped or left a gap");
  }
  auto appended = read_file(*runtime, core,
                            1 + append_count * record_size);
  require(appended.front() == std::byte{'A'}, "append damaged prefix");
  for (std::size_t slot = 0; slot < append_count; ++slot) {
    const auto value = appended[1 + slot * record_size];
    for (std::size_t byte = 0; byte < record_size; ++byte) {
      require(appended[1 + slot * record_size + byte] == value,
              "append record was interleaved");
    }
  }

  reset_virtual(0);
  constexpr std::size_t grown_size = 1024 * 1024 + 513;
  auto grown = run(*runtime, core->truncate(kInode, grown_size));
  require(grown && file_state.size == static_cast<std::int64_t>(grown_size),
          "truncate grow failed");
  const auto grown_bytes = read_file(*runtime, core, grown_size);
  require(std::all_of(grown_bytes.begin(), grown_bytes.end(),
                      [](std::byte value) { return value == std::byte{}; }),
          "truncate grow did not zero-fill");
  auto shrunk = run(*runtime, core->truncate(kInode, 513));
  require(shrunk && file_state.size == 513,
          "truncate shrink failed");
  std::array<std::byte, 1> eof{};
  auto eof_read = run(*runtime, core->read(kInode, 513, eof));
  require(eof_read && eof_read.value() == 0,
          "read past shrunken EOF returned data");

  reset_virtual(0);
  fail_allocation.store(true, std::memory_order_release);
  std::array<std::byte, 1> one{std::byte{1}};
  auto no_space = run(*runtime, core->write(kInode, 0, one, false));
  require(!no_space && no_space.error().value() == ENOSPC &&
              file_state.size == 0 && file_state.blocks.empty(),
          "ENOSPC did not roll back the reservation");
  fail_allocation.store(false, std::memory_order_release);

  auto boundaries_rolled_back = [] {
    return allocated_strata_pages() == 0 &&
        file_state.blocks[0].type == ORCHFS_CORE_SSD_BLOCK &&
        file_state.blocks[2].type == ORCHFS_CORE_SSD_BLOCK;
  };

  reset_ssd(file_size);
  const auto before_ensure_failure = read_file(*runtime, core, file_size);
  reset_path_observation();
  strata_ensure_fail_ordinal.store(1, std::memory_order_release);
  auto ensure_failure = run(
      *runtime, core->write(kInode, 1, large_partial, false));
  require(!ensure_failure && ensure_failure.error().value() == EIO &&
              strata_ensure_count.load(std::memory_order_acquire) == 2 &&
              transaction_abort_count.load(std::memory_order_acquire) == 1 &&
              device_write_count.load(std::memory_order_acquire) == 0 &&
              boundaries_rolled_back(),
          "second ensure_strata failure did not roll back the first");
  const auto queries_after_failure =
      block_query_count.load(std::memory_order_acquire);
  require(read_file(*runtime, core, file_size) == before_ensure_failure &&
              block_query_count.load(std::memory_order_acquire) ==
                  queries_after_failure,
          "failed STRATA planning changed data or invalidated extent cache");

  reset_ssd(file_size);
  strata_ensure_leaves_ssd.store(true, std::memory_order_release);
  auto invalid_conversion = run(
      *runtime, core->write(kInode, 1, large_partial, false));
  require(!invalid_conversion && invalid_conversion.error().value() == EIO &&
              transaction_abort_count.load(std::memory_order_acquire) == 1 &&
              device_read_count.load(std::memory_order_acquire) == 0 &&
              device_write_count.load(std::memory_order_acquire) == 0 &&
              boundaries_rolled_back(),
          "partial SSD mapping survived ensure_strata without safe failure");

  reset_ssd(file_size);
  device_write_error.store(EIO, std::memory_order_release);
  auto write_failure = run(
      *runtime, core->write(kInode, 1, large_partial, false));
  require(!write_failure && write_failure.error().value() == EIO &&
              transaction_abort_count.load(std::memory_order_acquire) == 1 &&
              transaction_commit_count.load(std::memory_order_acquire) == 0 &&
              boundaries_rolled_back(),
          "device write failure retained STRATA conversion");

  reset_ssd(file_size);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  device_flush_error.store(EIO, std::memory_order_release);
  auto flush_failure = run(
      *runtime, core->write(kInode, 1, large_partial, false));
  require(!flush_failure && flush_failure.error().value() == EIO &&
              device_write_bytes.load(std::memory_order_acquire) == 61440 &&
              device_flush_count.load(std::memory_order_acquire) == 0 &&
              last_persist_sequence.load(std::memory_order_acquire) == 0 &&
              transaction_abort_count.load(std::memory_order_acquire) == 1 &&
              boundaries_rolled_back(),
          "device flush failure retained STRATA conversion");

  reset_ssd(file_size);
  transaction_commit_error.store(EIO, std::memory_order_release);
  auto commit_failure = run(
      *runtime, core->write(kInode, 1, large_partial, false));
  require(!commit_failure && commit_failure.error().value() == EIO &&
              transaction_commit_count.load(std::memory_order_acquire) == 1 &&
              transaction_abort_count.load(std::memory_order_acquire) == 1 &&
              last_persist_sequence.load(std::memory_order_acquire) <
                  last_commit_sequence.load(std::memory_order_acquire) &&
              boundaries_rolled_back(),
          "journal commit failure retained STRATA conversion");

  reset_ssd(kBlockSize);
  device_error.store(EIO, std::memory_order_release);
  auto failed_read = run(*runtime, core->read(kInode, 0, one));
  require(!failed_read && failed_read.error().value() == EIO,
          "device submission failure was not propagated through the core");
  device_error.store(0, std::memory_order_release);
  auto synced = run(*runtime, core->sync(kInode));
  require(static_cast<bool>(synced), "core sync failed");

  reset_ssd(2 * kBlockSize);
  block_query_count.store(0, std::memory_order_release);
  (void)read_file(*runtime, core, 2 * kBlockSize);
  const auto queries_after_publish =
      block_query_count.load(std::memory_order_acquire);
  require(queries_after_publish == 2,
          "extent snapshot did not publish the complete mapping");
  (void)read_file(*runtime, core, 2 * kBlockSize);
  require(block_query_count.load(std::memory_order_acquire) ==
              queries_after_publish,
          "steady read traversed the mutable block index");
  const auto reads_before_aligned =
      device_read_count.load(std::memory_order_acquire);
  std::vector<std::byte> aligned_overwrite(2 * kBlockSize, std::byte{0x5a});
  auto overwritten = run(
      *runtime, core->write(kInode, 0, aligned_overwrite, false));
  require(overwritten && overwritten.value().bytes == aligned_overwrite.size(),
          "aligned extent-cache overwrite failed");
  require(block_query_count.load(std::memory_order_acquire) ==
                  queries_after_publish &&
              device_read_count.load(std::memory_order_acquire) ==
                  reads_before_aligned &&
              strata_ensure_count.load(std::memory_order_acquire) == 0 &&
              transaction_create_count.load(std::memory_order_acquire) == 0,
          "aligned overwrite traversed the mutable block index");

  reset_virtual(4 * kBlockSize);
  block_query_count.store(0, std::memory_order_release);
  std::vector<std::byte> large_virtual_source(
      2 * kBlockSize, std::byte{0x3a});
  auto large_virtual_write = run(
      *runtime,
      core->write(kInode, 1, large_virtual_source, false));
  require(large_virtual_write &&
              block_query_count.load(std::memory_order_acquire) == 3 &&
              strata_ensure_count.load(std::memory_order_acquire) == 0 &&
              transaction_create_count.load(std::memory_order_acquire) == 0 &&
              device_read_count.load(std::memory_order_acquire) == 0 &&
              device_write_count.load(std::memory_order_acquire) == 0,
          "large unaligned VIRTUAL overwrite left the stable fast path");
  std::vector<std::byte> large_virtual_readback(large_virtual_source.size());
  auto large_virtual_read = run(
      *runtime, core->read(kInode, 1, large_virtual_readback));
  require(large_virtual_read &&
              large_virtual_readback == large_virtual_source,
          "large unaligned VIRTUAL overwrite readback differed");

  reset_virtual(kBlockSize);
  block_query_count.store(0, std::memory_order_release);
  (void)read_file(*runtime, core, kBlockSize);
  const auto virtual_queries =
      block_query_count.load(std::memory_order_acquire);
  std::array<std::byte, kPageSize> partial_virtual{};
  std::fill(partial_virtual.begin(), partial_virtual.end(), std::byte{0x4c});
  auto partial_overwrite = run(
      *runtime, core->write(kInode, kPageSize, partial_virtual, false));
  require(partial_overwrite &&
              partial_overwrite.value().bytes == partial_virtual.size(),
          "partial virtual extent-cache overwrite failed");
  require(block_query_count.load(std::memory_order_acquire) == virtual_queries,
          "partial virtual overwrite traversed the mutable block index");
  std::vector<std::byte> partial_readback(partial_virtual.size());
  auto partial_read = run(
      *runtime, core->read(kInode, kPageSize, partial_readback));
  require(partial_read && partial_readback ==
                              std::vector<std::byte>(partial_virtual.begin(),
                                                     partial_virtual.end()),
          "partial virtual overwrite readback differed");

  for (std::size_t offset = 0; offset < kBlockSize; ++offset) {
    pmem[offset] = pattern(offset);
  }
  migration_candidate.store(true, std::memory_order_release);
  auto migrated = run(*runtime, core->migrate(1));
  require(migrated && !migrated.value(), "migration queue did not drain");
  require(file_state.blocks.front().type == ORCHFS_CORE_SSD_BLOCK &&
              file_state.blocks.front().ssd_offset ==
                  static_cast<std::int64_t>(2 * kBlockSize),
          "migration did not publish the SSD mapping");
  require(std::equal(pmem.begin(), pmem.begin() + kBlockSize,
                     device.begin() + 2 * kBlockSize),
          "migration device write did not preserve block data");
  require(device_flush_count.load(std::memory_order_acquire) == 0,
          "completion-durable migration issued a redundant device flush");
  const auto migrated_bytes = read_file(*runtime, core, kBlockSize);
  require(std::equal(migrated_bytes.begin(), migrated_bytes.end(),
                     pmem.begin()),
          "migrated SSD block readback differed from NVM data");

  reset_virtual(kBlockSize);
  for (std::size_t offset = 0; offset < kBlockSize; ++offset) {
    pmem[offset] = static_cast<std::byte>((offset * 43 + 9) % 251);
  }
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  migration_candidate.store(true, std::memory_order_release);
  auto flush_migrated = run(*runtime, core->migrate(1));
  require(flush_migrated && !flush_migrated.value(),
          "flush-durable migration queue did not drain");
  require(device_flush_count.load(std::memory_order_acquire) == 1,
          "flush-durable migration did not flush exactly once");
  require(file_state.blocks.front().type == ORCHFS_CORE_SSD_BLOCK,
          "flush-durable migration did not publish the SSD mapping");
  const auto flush_migrated_bytes = read_file(*runtime, core, kBlockSize);
  require(std::equal(flush_migrated_bytes.begin(),
                     flush_migrated_bytes.end(), pmem.begin()),
          "flush-durable migration readback differed from NVM data");

  auto idle = run(*runtime, core->migrate(1));
  require(idle && !idle.value(), "empty migration queue was not idle");

  constexpr std::size_t directory_slots = 140;
  std::vector<orchfs_core_dirent> directory_entries(directory_slots);
  std::vector<std::string> live_names;
  std::vector<std::uint64_t> live_offsets;
  for (std::size_t index = 0; index < directory_entries.size(); ++index) {
    auto& entry = directory_entries[index];
    entry.offset = static_cast<std::int64_t>(
        index * ORCHFS_CORE_DIRENT_SIZE);
    if (index % 11 == 5 || index == directory_entries.size() - 1) {
      entry.type = 0;
      continue;
    }
    const std::string name = "entry-" + std::to_string(index);
    entry.inode = static_cast<std::int64_t>(1000 + index);
    entry.name_length = static_cast<std::uint16_t>(name.size());
    entry.type = ORCHFS_CORE_REGULAR;
    std::memcpy(entry.name, name.data(), name.size());
    live_names.push_back(name);
    live_offsets.push_back(index * ORCHFS_CORE_DIRENT_SIZE);
  }
  reset_directory_ssd(directory_entries);
  const std::uint64_t directory_bytes = directory_entries.size() *
      ORCHFS_CORE_DIRENT_SIZE;
  std::array<orchfs::async::DirectoryRecord, 4> tail_records{};
  const std::size_t directory_owner = runtime->owner_for(kInode);
  const std::size_t requester_worker = (directory_owner + 1) %
      runtime->worker_count();
  std::atomic<std::size_t> cached_worker_before{
      std::numeric_limits<std::size_t>::max()};
  std::atomic<std::size_t> cached_worker_after{
      std::numeric_limits<std::size_t>::max()};
  const std::size_t snapshots_before_cached_misses =
      inode_snapshot_count.load(std::memory_order_acquire);

  auto cold_cached_zero = run(
      *runtime,
      cached_directory_read_on_worker(
          *runtime, core, requester_worker, 0,
          std::span<orchfs::async::DirectoryRecord>{}, cached_worker_before,
          cached_worker_after));
  require(cold_cached_zero && !cold_cached_zero.value().has_value() &&
              device_read_count.load(std::memory_order_acquire) == 0,
          "zero-capacity cached attempt bypassed a required cold validation");
  auto cold_cached_eof = run(
      *runtime,
      cached_directory_read_on_worker(
          *runtime, core, requester_worker, directory_bytes, tail_records,
          cached_worker_before, cached_worker_after));
  require(cold_cached_eof && !cold_cached_eof.value().has_value() &&
              device_read_count.load(std::memory_order_acquire) == 0 &&
              inode_snapshot_count.load(std::memory_order_acquire) ==
                  snapshots_before_cached_misses,
          "EOF cached attempt bypassed a required cold validation");

  auto zero_capacity = run(
      *runtime,
      core->read_directory(
          kInode, 0, std::span<orchfs::async::DirectoryRecord>{}));
  require(zero_capacity && zero_capacity.value().count == 0 &&
              zero_capacity.value().next_cursor == 0 &&
              device_read_count.load(std::memory_order_acquire) == 0,
          "zero-capacity readdir scanned or advanced the directory");

  auto at_directory_eof = run(
      *runtime,
      core->read_directory(kInode, directory_bytes, tail_records));
  require(at_directory_eof && at_directory_eof.value().count == 0 &&
              at_directory_eof.value().next_cursor == directory_bytes &&
              device_read_count.load(std::memory_order_acquire) == 0,
          "readdir at EOF scanned or changed the cursor");
  auto past_directory_eof = run(
      *runtime,
      core->read_directory(
          kInode, directory_bytes + ORCHFS_CORE_DIRENT_SIZE, tail_records));
  require(past_directory_eof && past_directory_eof.value().count == 0 &&
              past_directory_eof.value().next_cursor ==
                  directory_bytes + ORCHFS_CORE_DIRENT_SIZE &&
              device_read_count.load(std::memory_order_acquire) == 0,
          "readdir past EOF did not preserve its input cursor");

  constexpr std::uint64_t late_cursor =
      128U * ORCHFS_CORE_DIRENT_SIZE;
  reset_device_read_observation();
  device_fail_after_reads.store(1, std::memory_order_release);
  auto late_fault = run(
      *runtime, core->read_directory(kInode, late_cursor, tail_records));
  require(!late_fault && late_fault.error().value() == EIO &&
              device_read_count.load(std::memory_order_acquire) >= 2 &&
              first_device_read_offset.load(std::memory_order_acquire) == 0,
          "late directory fault did not fail an all-from-zero build");

  device_fail_after_reads.store(std::numeric_limits<std::size_t>::max(),
                                std::memory_order_release);
  reset_device_read_observation();
  auto cold_tail = run(
      *runtime, core->read_directory(kInode, late_cursor, tail_records));
  require(cold_tail && cold_tail.value().count == tail_records.size() &&
              device_read_count.load(std::memory_order_acquire) != 0 &&
              first_device_read_offset.load(std::memory_order_acquire) == 0,
          "small cold readdir did not rebuild the complete directory");
  const auto expected_tail = std::lower_bound(
      live_offsets.begin(), live_offsets.end(), late_cursor);
  require(static_cast<std::size_t>(live_offsets.end() - expected_tail) >=
              tail_records.size(),
          "directory fixture has too few tail entries");
  const std::size_t tail_index = static_cast<std::size_t>(
      expected_tail - live_offsets.begin());
  for (std::size_t index = 0; index < tail_records.size(); ++index) {
    require(std::string_view(tail_records[index].name.data(),
                             tail_records[index].name_length) ==
                    live_names[tail_index + index] &&
                tail_records[index].offset == static_cast<std::int64_t>(
                    live_offsets[tail_index + index] +
                    ORCHFS_CORE_DIRENT_SIZE),
            "cold readdir returned the wrong offset-ordered tail");
  }

  const std::size_t cold_device_reads =
      device_read_count.load(std::memory_order_acquire);
  const std::size_t snapshots_before_cached =
      inode_snapshot_count.load(std::memory_order_acquire);
  std::array<orchfs::async::DirectoryRecord, 4> cached_records{};
  auto requester_cached = run(
      *runtime,
      cached_directory_read_on_worker(
          *runtime, core, requester_worker, 0, cached_records,
          cached_worker_before, cached_worker_after));
  require(requester_cached && requester_cached.value().has_value() &&
              requester_cached.value()->count == cached_records.size() &&
              cached_worker_before.load(std::memory_order_acquire) ==
                  requester_worker &&
              cached_worker_after.load(std::memory_order_acquire) ==
                  requester_worker &&
              requester_worker != directory_owner &&
              device_read_count.load(std::memory_order_acquire) ==
                  cold_device_reads &&
              inode_snapshot_count.load(std::memory_order_acquire) ==
                  snapshots_before_cached,
          "cached readdir moved workers or touched owner-only core state");
  require(std::string_view(cached_records[0].name.data(),
                           cached_records[0].name_length) == live_names[0],
          "requester-side cached readdir returned the wrong first entry");

  std::vector<orchfs::async::DirectoryRecord> all_records(
      live_names.size() + 4);
  auto warm_full = run(
      *runtime, core->read_directory(kInode, 0, all_records));
  require(warm_full && warm_full.value().count == live_names.size() &&
              warm_full.value().next_cursor == directory_bytes &&
              device_read_count.load(std::memory_order_acquire) ==
                  cold_device_reads,
          "warm readdir read the device or mishandled trailing tombstones");
  for (std::size_t index = 0; index < live_names.size(); ++index) {
    require(std::string_view(all_records[index].name.data(),
                             all_records[index].name_length) ==
                    live_names[index] &&
                all_records[index].offset == static_cast<std::int64_t>(
                    live_offsets[index] + ORCHFS_CORE_DIRENT_SIZE),
            "warm readdir exposed a tombstone or changed physical order");
  }

  auto misaligned_directory_cursor = run(
      *runtime, core->read_directory(kInode, 1, tail_records));
  require(!misaligned_directory_cursor &&
              misaligned_directory_cursor.error().value() == EINVAL,
          "misaligned directory cursor was accepted");

  for (const std::size_t capacity : {std::size_t{1}, std::size_t{2}}) {
    std::uint64_t page_cursor = 0;
    std::size_t observed = 0;
    while (page_cursor < directory_bytes) {
      std::array<orchfs::async::DirectoryRecord, 2> page{};
      const auto before = page_cursor;
      auto page_result = run(
          *runtime,
          core->read_directory(
              kInode, page_cursor,
              std::span<orchfs::async::DirectoryRecord>(page).first(
                  capacity)));
      require(page_result && page_result.value().count <= capacity &&
                  page_result.value().next_cursor > before,
              "paginated readdir did not advance its physical cookie");
      for (std::size_t index = 0; index < page_result.value().count;
           ++index) {
        require(observed < live_names.size() &&
                    std::string_view(page[index].name.data(),
                                     page[index].name_length) ==
                        live_names[observed] &&
                    page[index].offset == static_cast<std::int64_t>(
                        live_offsets[observed] + ORCHFS_CORE_DIRENT_SIZE),
                "capacity-1/2 pagination duplicated or skipped an entry");
        ++observed;
      }
      page_cursor = page_result.value().next_cursor;
    }
    require(observed == live_names.size() && page_cursor == directory_bytes &&
                device_read_count.load(std::memory_order_acquire) ==
                    cold_device_reads,
            "capacity-1/2 pagination missed EOF or read the device");
  }

  auto strict_shutdown = run(*runtime, core->shutdown());
  require(static_cast<bool>(strict_shutdown),
          "strict core shutdown fence failed");
  core.reset();

  auto posix_core_result = orchfs::async::KfsCoroutineCore::create(*runtime);
  require(static_cast<bool>(posix_core_result),
          "POSIX-default KFS core create failed");
  auto posix_core = std::move(posix_core_result).value();
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  require(!posix_core->write_is_durable_on_completion(),
          "flush-backed POSIX durability capability was not published");
  device_durability.store(ORCHFS_DEVICE_DURABILITY_COMPLETION,
                          std::memory_order_release);
  require(posix_core->write_is_durable_on_completion(),
          "completion-backed POSIX durability capability was not published");

  reset_ssd(file_size);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  transaction_commit_paused.store(true, std::memory_order_release);
  auto write_submitted = runtime->submit(
      posix_core->write(kInode, 1, large_partial, false));
  require(static_cast<bool>(write_submitted),
          "POSIX write fixture was not submitted");
  auto write_handle = std::move(write_submitted).value();
  transaction_commit_entered.wait(false, std::memory_order_acquire);
  require(!write_handle.ready() &&
              device_flush_count.load(std::memory_order_acquire) == 0 &&
              last_commit_finish_sequence.load(std::memory_order_acquire) == 0,
          "POSIX write flushed the device or skipped its visibility commit");
  transaction_commit_paused.store(false, std::memory_order_release);
  transaction_commit_paused.notify_all();
  auto write_joined = std::move(write_handle).join();
  require(write_joined && write_joined.value() &&
              write_joined.value().value().bytes == large_partial.size() &&
              device_flush_count.load(std::memory_order_acquire) == 0 &&
              last_commit_finish_sequence.load(std::memory_order_acquire) != 0,
          "POSIX write did not await its visibility commit");

  auto posix_synced = run(*runtime, posix_core->sync(kInode));
  require(posix_synced &&
              device_flush_count.load(std::memory_order_acquire) == 1 &&
              last_flush_sequence.load(std::memory_order_acquire) <
                  last_persist_sequence.load(std::memory_order_acquire),
          "POSIX sync did not run its ordered device/PMEM fence");

  reset_ssd(file_size);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  auto close_node = run(*runtime, posix_core->open("/", O_RDWR, 0));
  require(static_cast<bool>(close_node),
          "POSIX close fixture did not retain its inode reference");
  auto closed = run(*runtime, posix_core->close(close_node.value()));
  require(closed &&
              device_flush_count.load(std::memory_order_acquire) == 0,
          "POSIX close became an implicit durability fence");

  reset_ssd(file_size);
  transaction_commit_error.store(EIO, std::memory_order_release);
  auto failed_write = run(
      *runtime, posix_core->write(kInode, 1, large_partial, false));
  require(!failed_write && failed_write.error().value() == EIO &&
              transaction_abort_count.load(std::memory_order_acquire) == 1,
          "POSIX write did not report its journal visibility failure");
  transaction_commit_error.store(0, std::memory_order_release);

  reset_ssd(file_size);
  device_durability.store(ORCHFS_DEVICE_DURABILITY_FLUSH,
                          std::memory_order_release);
  auto teardown_write = run(
      *runtime, posix_core->write(kInode, 1, large_partial, false));
  require(teardown_write &&
              device_flush_count.load(std::memory_order_acquire) == 0,
          "POSIX teardown fixture write failed or flushed early");
  auto shutdown = run(*runtime, posix_core->shutdown());
  require(shutdown &&
              device_flush_count.load(std::memory_order_acquire) == 1,
          "POSIX shutdown did not complete its device/PMEM fence");
  posix_core.reset();

  test_cache_disabled_read_path(*runtime);
  test_read_cache_deferred_dma(*runtime);
  test_read_cache_reported_capacity(*runtime);
  test_cached_mixed_tier_reads(*runtime);
  test_cached_full_block_overwrite(*runtime);
  test_cached_partial_write(*runtime);
  test_cached_merge_page(*runtime);
  test_cached_uncertain_mapping_retirement(*runtime);
  test_cached_truncate(*runtime);
  test_cached_migration(*runtime);
  test_read_cache_eviction(*runtime);
  test_cached_failed_commit(*runtime);
  test_read_cache_concurrent_fills(*runtime);
  test_cross_worker_retirement(*runtime);

  require(dma_registrations.load(std::memory_order_acquire) == 0,
          "read cache arenas were not unregistered on teardown");

  runtime->request_stop();
  require(static_cast<bool>(runtime->join()), "Runtime shutdown failed");
  runtime.reset();

  orchfs::async::RuntimeOptions single_options;
  single_options.worker_count = 1;
  auto single_created =
      orchfs::async::Runtime::create(std::move(single_options));
  require(static_cast<bool>(single_created),
          "single-worker Runtime create failed");
  auto single_runtime = std::move(single_created).value();
  auto single_core_result =
      orchfs::async::KfsCoroutineCore::create(
          *single_runtime, orchfs::async::DurabilityMode::strict);
  require(static_cast<bool>(single_core_result),
          "single-worker KFS core create failed");
  auto single_core = std::move(single_core_result).value();
  reset_virtual(0);
  std::atomic<bool> stop_heartbeat{false};
  auto heartbeat_submitted = single_runtime->submit(
      heartbeat(stop_heartbeat));
  auto truncate_submitted = single_runtime->submit(
      single_core->truncate(kInode, 2 * 1024 * 1024 + 513));
  require(heartbeat_submitted && truncate_submitted,
          "single-worker progress tasks were not submitted");
  auto truncate_joined = std::move(truncate_submitted).value().join();
  require(truncate_joined && truncate_joined.value(),
          "single-worker truncate did not complete");
  stop_heartbeat.store(true, std::memory_order_release);
  auto heartbeat_joined = std::move(heartbeat_submitted).value().join();
  require(heartbeat_joined && heartbeat_joined.value() &&
              heartbeat_joined.value().value() > 1,
          "single-worker heartbeat did not progress during complex I/O");
  auto single_shutdown = run(*single_runtime, single_core->shutdown());
  require(static_cast<bool>(single_shutdown),
          "single-worker core shutdown fence failed");
  single_core.reset();
  single_runtime->request_stop();
  require(static_cast<bool>(single_runtime->join()),
          "single-worker Runtime shutdown failed");
  orchfs_repro_trace_flush();
  return 0;
}
