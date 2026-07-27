#include "orchfs/async/kfs_coroutine_core.hpp"

#include "orchfs/async/block_device.hpp"
#include "orchfs/async/detail/concurrency.hpp"
#include "orchfs/async/detail/namespace_coordinator.hpp"
#include "orchfs/async/detail/range_lock.hpp"
#include "orchfs/async/range_arbiter.hpp"
#include "orchfs/async/repro_trace.hpp"
#include "orchfs/async/runtime.hpp"

#include <boost/container/small_vector.hpp>

extern "C" {
#include "../KernelFS/async_device.h"
#include "../LibFS/kfs_core_api.h"
#include "../LibFS/lib_log.h"
#include "../LibFS/migrate.h"
}

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <linux/magic.h>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <system_error>
#include <type_traits>
#include <unistd.h>
#include <unordered_set>
#include <utility>
#include <vector>

namespace orchfs::async {
namespace {

constexpr std::uint64_t kPageSize = 4096;
constexpr std::uint64_t kBlockSize = 32U * 1024U;
constexpr std::size_t kBufferMetadataSize = 128;
constexpr std::size_t kBufferMetadataEntries =
    kBufferMetadataSize / sizeof(std::int16_t);
constexpr std::int16_t kMaximumBufferSegments = 12;
constexpr std::size_t kStrataSsdPageThreshold = 6;
constexpr std::size_t kPipelinedWriteThreshold = 256U * 1024U;
constexpr std::uint64_t kMaximumFileSize =
    std::uint64_t{1} << (42U + 15U);
constexpr std::uint64_t kWholeFile =
    std::numeric_limits<std::uint64_t>::max();
constexpr std::size_t kYieldBytes = 1024U * 1024U;
constexpr std::size_t kDirectoryWindowEntries = 64;
constexpr int kSsdBlockExtent = 6;
// Associativity floor. The set count is rounded down to a power of two so the
// set index stays a mask; the ways left over by that rounding are handed back
// as extra associativity, which keeps a non-power-of-two budget from losing
// close to half of the arena. That rounding alone can never reach twice the
// floor, so the linear scan of a set stays bounded.
constexpr std::uint32_t kReadCacheWays = 4;
constexpr std::uint32_t kNoReadCacheSlot =
    std::numeric_limits<std::uint32_t>::max();
// Per-worker block ceiling. The slot index is 32-bit and kNoReadCacheSlot
// reserves its maximum value, so a budget beyond this has no representable
// geometry. Rejecting it keeps a nonsense budget from being reshaped into a
// valid one, including on the path where the physical-memory query fails.
constexpr std::size_t kReadCacheMaximumBlocksPerWorker = kNoReadCacheSlot;
constexpr std::size_t kHugePageSize = 2U * 1024U * 1024U;

static_assert(ORCHFS_CORE_PAGE_COUNT == kBlockSize / kPageSize);
static_assert(sizeof(orchfs_core_dirent) == ORCHFS_CORE_DIRENT_SIZE);
static_assert(ORCHFS_CORE_DIRENT_SIZE == kDirectoryStorageRecordSize);

using detail::errno_failure;

NodeType node_type(int type) noexcept {
  switch (type) {
    case ORCHFS_CORE_DIRECTORY:
      return NodeType::directory;
    case ORCHFS_CORE_REGULAR:
      return NodeType::regular;
    default:
      return NodeType::unknown;
  }
}

OpenedNode opened_node(const orchfs_core_inode& inode) noexcept {
  return OpenedNode{.inode = inode.inode, .type = node_type(inode.type)};
}

FileStat file_stat(const orchfs_core_inode& inode) noexcept {
  return FileStat{
      .device = 0,
      .inode = static_cast<std::uint64_t>(inode.inode),
      .mode = static_cast<std::uint64_t>(
          static_cast<std::uint32_t>(inode.mode)),
      .link_count = static_cast<std::uint64_t>(inode.link_count),
      .uid = static_cast<std::uint64_t>(static_cast<std::uint32_t>(inode.uid)),
      .gid = static_cast<std::uint64_t>(static_cast<std::uint32_t>(inode.gid)),
      .rdev = 0,
      .size = inode.size,
      .block_size = static_cast<std::int64_t>(kPageSize),
      .blocks = inode.size <= 0 ? 0 : (inode.size + 511) / 512,
      .atime_seconds = inode.atime_seconds,
      .atime_nanoseconds = inode.atime_nanoseconds,
      .mtime_seconds = inode.mtime_seconds,
      .mtime_nanoseconds = inode.mtime_nanoseconds,
      .ctime_seconds = inode.ctime_seconds,
      .ctime_nanoseconds = inode.ctime_nanoseconds,
  };
}

std::uint64_t range_length(std::uint64_t offset, std::size_t length) noexcept {
  if (length == 0) {
    return 1;
  }
  return length > kWholeFile - offset ? kWholeFile : length;
}

struct ReadScratch {
  // Populated only when the block lands in a private buffer; a cache-backed
  // fill leaves it empty and points buffer at the reserved slot instead.
  std::vector<std::byte> block;
  std::byte* buffer{};
  std::byte* destination{};
  std::size_t block_offset{};
  std::size_t length{};
  orchfs_core_block mapping{};
  bool strata{};
  std::uint32_t cache_slot{kNoReadCacheSlot};
  std::uint64_t cache_token{};
};

// The part of one write request that lands in a single block: where it starts
// inside the block and how many bytes it covers.
struct BlockSlice {
  std::size_t inside{};
  std::size_t chunk{};
};

struct PmemWrite {
  std::int64_t offset{};
  const std::byte* source{};
  std::size_t length{};
};

struct MetadataWrite {
  std::int64_t offset{};
  std::array<std::int16_t, kBufferMetadataEntries> value{};
};

struct MergePage {
  std::vector<std::byte> page;
  std::int64_t ssd_offset{};
  std::int64_t nvm_offset{};
  std::array<std::int16_t, kBufferMetadataEntries> metadata{};
};

struct CachedExtent {
  std::uint64_t first_block{};
  std::uint64_t block_count{};
  orchfs_core_block mapping{};
};

struct ExtentSnapshot {
  std::uint64_t generation{};
  std::uint64_t file_size{};
  std::vector<CachedExtent> extents;
};

// Per-inode coherence record: the mapping snapshot the inode was last
// published with, and the retirement counter for its cached data blocks. The
// slot for an inode is never reused, so a worker that cached a block under one
// epoch can recognize a bump published by any other worker.
struct InodeCacheEntry {
  std::atomic<InodeNumber> inode{-1};
  std::atomic<std::uint64_t> next_generation{1};
  std::atomic<std::shared_ptr<const ExtentSnapshot>> snapshot{};
  std::atomic<std::uint64_t> data_epoch{};
};

bool mergeable_ssd_extent(const CachedExtent& previous,
                          std::uint64_t logical_block,
                          const orchfs_core_block& mapping) noexcept {
  if (previous.mapping.type != ORCHFS_CORE_SSD_BLOCK ||
      mapping.type != ORCHFS_CORE_SSD_BLOCK ||
      previous.first_block + previous.block_count != logical_block ||
      previous.mapping.ssd_device_offset < 0 ||
      mapping.ssd_device_offset < 0) {
    return false;
  }
  const auto count = static_cast<std::int64_t>(previous.block_count);
  return count <=
             (std::numeric_limits<std::int64_t>::max() -
              previous.mapping.ssd_device_offset) /
                 static_cast<std::int64_t>(kBlockSize) &&
         previous.mapping.ssd_device_offset +
                 count * static_cast<std::int64_t>(kBlockSize) ==
             mapping.ssd_device_offset;
}

void append_extent(std::vector<CachedExtent>& extents,
                   std::uint64_t logical_block,
                   const orchfs_core_block& mapping) {
  if (!extents.empty() &&
      mergeable_ssd_extent(extents.back(), logical_block, mapping)) {
    ++extents.back().block_count;
    return;
  }
  extents.push_back(CachedExtent{
      .first_block = logical_block,
      .block_count = 1,
      .mapping = mapping,
  });
}

void append_cached_extent(std::vector<CachedExtent>& extents,
                          CachedExtent extent) {
  if (extent.block_count == 0) {
    return;
  }
  if (!extents.empty() && extent.mapping.type == ORCHFS_CORE_SSD_BLOCK &&
      mergeable_ssd_extent(extents.back(), extent.first_block,
                           extent.mapping)) {
    extents.back().block_count += extent.block_count;
    return;
  }
  extents.push_back(std::move(extent));
}

bool mapping_from_snapshot(const ExtentSnapshot& snapshot,
                           std::uint64_t logical_block,
                           orchfs_core_block& mapping) noexcept {
  const auto found = std::upper_bound(
      snapshot.extents.begin(), snapshot.extents.end(), logical_block,
      [](std::uint64_t block, const CachedExtent& extent) {
        return block < extent.first_block;
      });
  if (found == snapshot.extents.begin()) {
    return false;
  }
  const auto& extent = *std::prev(found);
  if (logical_block < extent.first_block ||
      logical_block - extent.first_block >= extent.block_count) {
    return false;
  }
  mapping = extent.mapping;
  if (mapping.type == ORCHFS_CORE_SSD_BLOCK) {
    const auto delta = logical_block - extent.first_block;
    if (delta > static_cast<std::uint64_t>(
                    std::numeric_limits<std::int64_t>::max() /
                    static_cast<std::int64_t>(kBlockSize))) {
      return false;
    }
    mapping.ssd_device_offset +=
        static_cast<std::int64_t>(delta * kBlockSize);
    mapping.file_block += static_cast<std::int64_t>(delta);
  }
  return true;
}

int read_metadata(
    std::int64_t offset,
    std::array<std::int16_t, kBufferMetadataEntries>& metadata) noexcept {
  if (offset < 0) {
    return EIO;
  }
  const int error = orchfs_core_read_pmem(offset, metadata.data(),
                                          kBufferMetadataSize);
  if (error != 0) {
    return error;
  }
  return metadata[0] < 0 || metadata[0] > kMaximumBufferSegments ? EIO : 0;
}

int overlay_page(
    std::span<std::byte> destination, std::int64_t nvm_offset,
    const std::array<std::int16_t, kBufferMetadataEntries>& metadata) {
  if (nvm_offset < 0 || destination.size() != kPageSize) {
    return EIO;
  }
  std::array<std::byte, kPageSize> cached{};
  int error = orchfs_core_read_pmem(nvm_offset, cached.data(), cached.size());
  if (error != 0) {
    return error;
  }
  for (std::int16_t segment = 0; segment < metadata[0]; ++segment) {
    const auto start = metadata[1 + segment * 2];
    const auto length = metadata[2 + segment * 2];
    if (start < 0 || length < 0 ||
        static_cast<std::size_t>(start) > destination.size() ||
        static_cast<std::size_t>(length) >
            destination.size() - static_cast<std::size_t>(start)) {
      return EIO;
    }
    std::memcpy(destination.data() + start, cached.data() + start,
                static_cast<std::size_t>(length));
  }
  return 0;
}

// DRAM backing for the read cache. The device layer only accepts a DMA
// registration for pinned huge pages: a transparent hugepage is neither pinned
// nor guaranteed to materialize, and its physical backing can move under
// compaction or migration while the controller still holds the translation.
// The arena therefore takes explicit hugetlb pages when the pool has room and
// registers only then; otherwise it falls back to an ordinary mapping that is
// never registered, and fills stage through the device layer's bounce buffers.
class ReadCacheArena final {
 public:
  ReadCacheArena() = default;
  ReadCacheArena(const ReadCacheArena&) = delete;
  ReadCacheArena& operator=(const ReadCacheArena&) = delete;
  // Moving hands over the mapping without touching it, so the shard pointers
  // into the arena stay valid.
  ReadCacheArena(ReadCacheArena&& other) noexcept
      : address_(std::exchange(other.address_, nullptr)),
        size_(std::exchange(other.size_, 0)),
        hugepage_backed_(std::exchange(other.hugepage_backed_, false)),
        registered_(std::exchange(other.registered_, false)) {}
  ~ReadCacheArena() { release(); }

  [[nodiscard]] bool reserve(std::size_t bytes) noexcept {
    release();
    if (bytes == 0 || bytes > std::numeric_limits<std::size_t>::max() -
                                  (kHugePageSize - 1)) {
      return false;
    }
    const std::size_t rounded =
        (bytes + kHugePageSize - 1) & ~(kHugePageSize - 1);
    void* mapping = MAP_FAILED;
#ifdef MAP_HUGETLB
    mapping = ::mmap(nullptr, rounded, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB, -1, 0);
#endif
    hugepage_backed_ = mapping != MAP_FAILED;
    if (!hugepage_backed_) {
      mapping = ::mmap(nullptr, rounded, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
      if (mapping == MAP_FAILED) {
        return false;
      }
    }
    address_ = static_cast<std::byte*>(mapping);
    size_ = rounded;
#ifdef MADV_HUGEPAGE
    if (!hugepage_backed_) {
      (void)::madvise(address_, size_, MADV_HUGEPAGE);
    }
#endif
    prefault();
    (void)attach();
    return true;
  }

  [[nodiscard]] int attach() noexcept {
    if (address_ == nullptr) {
      return 0;
    }
    if (!hugepage_backed_) {
      return ENOTSUP;
    }
    if (registered_) {
      return 0;
    }
    const int error = orchfs_device_register_dma_region(address_, size_);
    registered_ = error == 0;
    return error;
  }

  [[nodiscard]] int detach() noexcept {
    if (!registered_) {
      return 0;
    }
    registered_ = false;
    return orchfs_device_unregister_dma_region(address_, size_);
  }

  void release() noexcept {
    if (address_ == nullptr) {
      return;
    }
    // Reached from the destructor, which has no way to report; the device seam
    // is torn down through detach() so a failure there stays visible.
    (void)detach();
    (void)::munmap(address_, size_);
    address_ = nullptr;
    size_ = 0;
    hugepage_backed_ = false;
  }

  [[nodiscard]] std::byte* data() const noexcept { return address_; }

 private:
  // Fault the whole arena in before the first fill so a device read never
  // resolves an address that has no page behind it yet. The kernel zeroes each
  // page as it faults, so one store per page carries the same guarantee as
  // writing every byte.
  void prefault() noexcept {
#ifdef MADV_POPULATE_WRITE
    if (::madvise(address_, size_, MADV_POPULATE_WRITE) == 0) {
      return;
    }
#endif
    const long ordinary_page = ::sysconf(_SC_PAGESIZE);
    const std::size_t stride = hugepage_backed_
        ? kHugePageSize
        : (ordinary_page > 0 ? static_cast<std::size_t>(ordinary_page)
                             : static_cast<std::size_t>(kPageSize));
    for (std::size_t position = 0; position < size_; position += stride) {
      address_[position] = std::byte{};
    }
  }

  std::byte* address_{};
  std::size_t size_{};
  bool hugepage_backed_{};
  bool registered_{};
};

// filling marks a slot whose device read is still outstanding. Such a slot can
// neither serve a hit nor be evicted, because concurrent reads of different
// blocks compete for the same ways while their fills are in flight. token
// removes the shard's dependence on the range arbiter granularity: an
// invalidation that lands during a fill bumps it so the reader drops a result
// the mutation already superseded instead of publishing it.
enum class ReadCacheState : std::uint8_t { free, valid, filling };

// Cache key seed of one inode. Hoisted out of the shard because a request
// walks many blocks of a single inode and the hash does not change between
// them.
[[nodiscard]] std::uint64_t read_cache_inode_hash(InodeNumber inode) noexcept {
  return detail::fmix64<false>(static_cast<std::uint64_t>(inode));
}

struct ReadCacheSlot {
  InodeNumber inode{-1};
  std::uint64_t block_index{};
  std::uint64_t epoch{};
  std::uint64_t token{};
  std::uint64_t last_use{};
  ReadCacheState state{ReadCacheState::free};
};

// Worker-local cache of device-backed blocks for one inode-owner lane. Every
// entry belongs to an inode this worker owns, so no slot is reachable from
// another worker and the shard needs no synchronization of its own.
class alignas(64) ReadCacheShard final {
 public:
  void configure(std::byte* storage, std::uint32_t sets,
                 std::uint32_t ways) {
    storage_ = storage;
    sets_ = sets;
    ways_ = ways;
    slots_.assign(static_cast<std::size_t>(sets) * ways, ReadCacheSlot{});
  }

  [[nodiscard]] std::byte* find(std::uint64_t inode_hash, InodeNumber inode,
                                std::uint64_t block_index,
                                std::uint64_t epoch) noexcept {
    const std::uint32_t set = set_index(inode_hash, block_index);
    for (std::uint32_t way = 0; way < ways_; ++way) {
      auto& slot = slots_[tag_index(set, way)];
      if (slot.state != ReadCacheState::valid || slot.inode != inode ||
          slot.block_index != block_index) {
        continue;
      }
      if (slot.epoch != epoch) {
        slot = ReadCacheSlot{};
        continue;
      }
      slot.last_use = ++clock_;
      return block(set, way);
    }
    return nullptr;
  }

  // Take a way of the set for an outstanding fill and report the buffer the
  // device has to land in, or nullptr when every way is already filling.
  [[nodiscard]] std::byte* reserve(std::uint64_t inode_hash, InodeNumber inode,
                                   std::uint64_t block_index,
                                   std::uint64_t epoch,
                                   std::uint32_t& reserved,
                                   std::uint64_t& token) noexcept {
    const std::uint32_t set = set_index(inode_hash, block_index);
    std::uint32_t victim = kNoReadCacheSlot;
    std::uint32_t victim_way = 0;
    std::uint64_t oldest = std::numeric_limits<std::uint64_t>::max();
    for (std::uint32_t way = 0; way < ways_; ++way) {
      const std::uint32_t index = tag_index(set, way);
      const auto& slot = slots_[index];
      if (slot.state == ReadCacheState::filling) {
        continue;
      }
      if (slot.state == ReadCacheState::free) {
        victim = index;
        victim_way = way;
        break;
      }
      if (slot.last_use < oldest) {
        oldest = slot.last_use;
        victim = index;
        victim_way = way;
      }
    }
    if (victim == kNoReadCacheSlot) {
      return nullptr;
    }
    auto& slot = slots_[victim];
    slot.inode = inode;
    slot.block_index = block_index;
    slot.epoch = epoch;
    slot.token = ++next_token_;
    slot.last_use = ++clock_;
    slot.state = ReadCacheState::filling;
    reserved = victim;
    token = slot.token;
    return block(set, victim_way);
  }

  void publish(std::uint32_t reserved, std::uint64_t token) noexcept {
    auto& slot = slots_[reserved];
    if (slot.state != ReadCacheState::filling) {
      return;
    }
    if (slot.token != token) {
      slot = ReadCacheSlot{};
      return;
    }
    slot.state = ReadCacheState::valid;
    slot.last_use = ++clock_;
  }

  void discard(std::uint32_t reserved) noexcept {
    auto& slot = slots_[reserved];
    if (slot.state == ReadCacheState::filling) {
      slot = ReadCacheSlot{};
    }
  }

  // Bring every copy of one block in line with a mutation that has landed on
  // the device. Empty content drops them all; otherwise one copy whose fill
  // epoch is still current keeps the block and takes the new bytes, and the
  // rest are retired so the shard cannot hold a version the mutation did not
  // produce. Content is supplied only for a full-block overwrite, so it is
  // either empty or exactly one block long.
  void refresh(std::uint64_t inode_hash, InodeNumber inode,
               std::uint64_t block_index, std::uint64_t epoch,
               std::span<const std::byte> content) noexcept {
    const std::uint32_t set = set_index(inode_hash, block_index);
    std::uint32_t target = kNoReadCacheSlot;
    std::uint32_t target_way = 0;
    for (std::uint32_t way = 0; way < ways_; ++way) {
      const std::uint32_t index = tag_index(set, way);
      auto& slot = slots_[index];
      if (slot.inode != inode || slot.block_index != block_index) {
        continue;
      }
      if (slot.state == ReadCacheState::filling) {
        slot.token = ++next_token_;
        continue;
      }
      if (target == kNoReadCacheSlot && !content.empty() &&
          slot.epoch == epoch) {
        target = index;
        target_way = way;
        continue;
      }
      slot = ReadCacheSlot{};
    }
    if (target == kNoReadCacheSlot) {
      return;
    }
    std::memcpy(block(set, target_way), content.data(), content.size());
    slots_[target].last_use = ++clock_;
  }

 private:
  [[nodiscard]] std::uint32_t set_index(
      std::uint64_t inode_hash, std::uint64_t block_index) const noexcept {
    return static_cast<std::uint32_t>((inode_hash + block_index) &
                                      (sets_ - 1U));
  }

  // Every probe scans one set, so its tags are laid out set-major and share as
  // few cache lines as the slot size allows.
  [[nodiscard]] std::uint32_t tag_index(std::uint32_t set,
                                        std::uint32_t way) const noexcept {
    return set * ways_ + way;
  }

  // The data arena stays way-major, which keeps consecutive logical blocks of
  // one inode in consecutive arena addresses while a way stays free and is
  // what lets the device layer merge the requests of a sequential cold read.
  [[nodiscard]] std::byte* block(std::uint32_t set,
                                 std::uint32_t way) const noexcept {
    return storage_ +
           (static_cast<std::size_t>(way) * sets_ + set) * kBlockSize;
  }

  std::vector<ReadCacheSlot> slots_;
  std::byte* storage_{};
  std::uint32_t sets_{1};
  std::uint32_t ways_{};
  std::uint64_t clock_{};
  std::uint64_t next_token_{};
};

[[nodiscard]] std::size_t physical_memory_bytes() noexcept {
  const long pages = ::sysconf(_SC_PHYS_PAGES);
  const long page_size = ::sysconf(_SC_PAGESIZE);
  if (pages <= 0 || page_size <= 0) {
    return 0;
  }
  return static_cast<std::size_t>(pages) * static_cast<std::size_t>(page_size);
}

class ReadCache final {
 public:
  [[nodiscard]] bool configure(std::size_t bytes, std::size_t worker_count) {
    // A budget the machine cannot hold is a mistyped configuration rather than
    // a request to pre-fault an arena larger than RAM, so it is rejected here
    // instead of at the first touch of the mapping.
    const std::size_t physical = physical_memory_bytes();
    if (physical != 0 && bytes > physical) {
      return false;
    }
    const std::size_t per_worker = worker_count == 0
        ? 0
        : bytes / kBlockSize / worker_count;
    if (per_worker == 0 || per_worker > kReadCacheMaximumBlocksPerWorker) {
      return false;
    }
    const auto sets = static_cast<std::uint32_t>(
        std::bit_floor(std::max<std::size_t>(per_worker / kReadCacheWays, 1)));
    const auto ways = static_cast<std::uint32_t>(per_worker / sets);
    const std::size_t slots = static_cast<std::size_t>(sets) * ways;
    if (!arena_.reserve(slots * worker_count * kBlockSize)) {
      return false;
    }
    shards_.resize(worker_count);
    for (std::size_t worker = 0; worker < worker_count; ++worker) {
      shards_[worker].configure(
          arena_.data() + worker * slots * kBlockSize, sets, ways);
    }
    bytes_ = slots * worker_count * kBlockSize;
    return true;
  }

  [[nodiscard]] bool enabled() const noexcept { return !shards_.empty(); }

  // Capacity actually reserved, which the power-of-two set count can round
  // below the requested budget. Reported so an operator sees what they got.
  [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

  [[nodiscard]] int attach_device() noexcept { return arena_.attach(); }

  [[nodiscard]] int detach_device() noexcept { return arena_.detach(); }

  // The worker's shard, or nullptr when no cache is configured.
  [[nodiscard]] ReadCacheShard* shard(std::size_t worker) noexcept {
    return worker < shards_.size() ? &shards_[worker] : nullptr;
  }

 private:
  ReadCacheArena arena_;
  std::vector<ReadCacheShard> shards_;
  std::size_t bytes_{};
};

class LogTransaction final {
 public:
  static Result<std::unique_ptr<LogTransaction>> create() {
    orchfs_log_transaction* transaction = nullptr;
    const int error = orchfs_log_transaction_create(&transaction);
    if (error != 0) {
      return errno_failure<std::unique_ptr<LogTransaction>>(error);
    }
    try {
      return Result<std::unique_ptr<LogTransaction>>::success(
          std::unique_ptr<LogTransaction>(new LogTransaction(transaction)));
    } catch (const std::bad_alloc&) {
      orchfs_log_transaction_abort(transaction);
      return errno_failure<std::unique_ptr<LogTransaction>>(ENOMEM);
    }
  }

  ~LogTransaction() {
    if (transaction_ != nullptr) {
      orchfs_log_transaction_abort(transaction_);
    }
  }

  LogTransaction(const LogTransaction&) = delete;
  LogTransaction& operator=(const LogTransaction&) = delete;

  template <typename Function>
  decltype(auto) invoke(Function&& function) {
    orchfs_log_transaction_bind(transaction_);
    if constexpr (std::is_void_v<std::invoke_result_t<Function>>) {
      std::forward<Function>(function)();
      orchfs_log_transaction_unbind(transaction_);
    } else {
      auto result = std::forward<Function>(function)();
      orchfs_log_transaction_unbind(transaction_);
      return result;
    }
  }

  int add_pmem(std::int64_t offset, const void* data,
               std::size_t length) noexcept {
    if (length > static_cast<std::size_t>(
                     std::numeric_limits<std::int32_t>::max())) {
      return EOVERFLOW;
    }
    return orchfs_log_transaction_add_pmem(
        transaction_, offset, data, static_cast<std::int32_t>(length));
  }

  orchfs_log_transaction* release() noexcept {
    return std::exchange(transaction_, nullptr);
  }

  orchfs_log_transaction* get() const noexcept { return transaction_; }

 private:
  explicit LogTransaction(orchfs_log_transaction* transaction) noexcept
      : transaction_(transaction) {}

  orchfs_log_transaction* transaction_{};
};

class JournalService final {
 public:
  explicit JournalService(Runtime& runtime) : runtime_(&runtime) {
    auto registered = runtime.register_poller(0, &JournalService::poll, this);
    if (!registered) {
      throw std::system_error(registered.error());
    }
    registration_ = std::move(registered).value();
  }

  ~JournalService() {
    registration_.reset();
    if (!inbox_.empty() || local_ != nullptr) {
      std::terminate();
    }
  }

  JournalService(const JournalService&) = delete;
  JournalService& operator=(const JournalService&) = delete;

  class CommitAwaiter final {
   public:
    enum class State : std::uint8_t { submitting, suspended, completed };

    struct NextLink {
      [[nodiscard, gnu::always_inline]] static CommitAwaiter* next(
          const CommitAwaiter& node) noexcept {
        return node.next_;
      }
      [[gnu::always_inline]] static void set_next(
          CommitAwaiter& node, CommitAwaiter* value) noexcept {
        node.next_ = value;
      }
    };

    CommitAwaiter(JournalService& service,
                  orchfs_log_transaction* transaction) noexcept
        : service_(&service), transaction_(transaction),
          trace_started_ns_(transaction != nullptr
                                ? orchfs_repro_trace_begin()
                                : 0) {
      if (transaction_ != nullptr &&
          orchfs_log_transaction_is_empty(transaction_) != 0) {
        const int error = orchfs_log_transaction_commit(
            std::exchange(transaction_, nullptr));
        if (error != 0) {
          error_ = std::error_code(error, std::generic_category());
        }
        finish_trace(error);
      } else if (transaction_ != nullptr) {
#ifdef ORCHFS_REPRO_TRACE_ENABLED
        queue_trace_started_ns_ = orchfs_repro_trace_begin();
#endif
      }
    }

    ~CommitAwaiter() {
      const int error = error_ ? error_.value() : ECANCELED;
      finish_queue_trace(error);
      finish_trace(error);
    }

    bool await_ready() const noexcept { return transaction_ == nullptr; }

    bool await_suspend(std::coroutine_handle<> continuation) noexcept {
      if (Runtime::current() != service_->runtime_ ||
          Runtime::current_worker() == detail::no_worker) {
        error_ = make_error_code(Errc::not_in_runtime);
        orchfs_log_transaction_abort(
            std::exchange(transaction_, nullptr));
        finish_queue_trace(error_.value());
        finish_trace(error_.value());
        return false;
      }
      continuation_ = continuation;
      worker_ = Runtime::current_worker();
      service_->inbox_.push(*this);
      if (!service_->runtime_->notify(0)) {
        std::terminate();
      }
      const auto previous = state_.exchange(
          State::suspended, std::memory_order_acq_rel);
      if (previous == State::completed) {
        continuation_ = {};
        return false;
      }
      if (previous != State::submitting) {
        std::terminate();
      }
      return true;
    }

    Result<void> await_resume() const noexcept {
      return error_ ? Result<void>::failure(error_)
                    : Result<void>::success();
    }

   private:
    orchfs_log_transaction* take_transaction() noexcept {
      finish_queue_trace(0);
      return std::exchange(transaction_, nullptr);
    }

    void complete_on_owner(int error) noexcept {
      if (error != 0) {
        error_ = std::error_code(error, std::generic_category());
      }
      finish_trace(error);
      const auto previous = state_.exchange(
          State::completed, std::memory_order_acq_rel);
      if (previous == State::submitting) {
        return;
      }
      if (previous != State::suspended) {
        std::terminate();
      }
      const auto continuation =
          std::exchange(continuation_, std::coroutine_handle<>{});
      if (!continuation ||
          !service_->runtime_->schedule(continuation, worker_)) {
        std::terminate();
      }
    }

    void finish_trace(int error) noexcept {
      if (trace_started_ns_ == 0) {
        return;
      }
      orchfs_repro_trace_end(ORCHFS_TRACE_JOURNAL_COMMIT, 0,
                             trace_started_ns_, 0, 1, error);
      trace_started_ns_ = 0;
    }

    void finish_queue_trace(int error) noexcept {
#ifdef ORCHFS_REPRO_TRACE_ENABLED
      if (queue_trace_started_ns_ == 0) {
        return;
      }
      orchfs_repro_trace_end(ORCHFS_TRACE_JOURNAL_QUEUE_WAIT, 0,
                             queue_trace_started_ns_, 0, 1, error);
      queue_trace_started_ns_ = 0;
#else
      (void)error;
#endif
    }

    JournalService* service_{};
    orchfs_log_transaction* transaction_{};
    CommitAwaiter* next_{};
    std::size_t worker_{detail::no_worker};
    std::coroutine_handle<> continuation_{};
    std::error_code error_;
    std::uint64_t trace_started_ns_{};
#ifdef ORCHFS_REPRO_TRACE_ENABLED
    std::uint64_t queue_trace_started_ns_{};
#endif
    std::atomic<State> state_{State::submitting};

    friend class JournalService;
  };

  CommitAwaiter commit(orchfs_log_transaction* transaction) noexcept {
    return CommitAwaiter(*this, transaction);
  }

 private:
  static Runtime::PollState poll(void* context) noexcept {
    return static_cast<JournalService*>(context)->poll_once();
  }

  Runtime::PollState poll_once() noexcept {
    if (local_ == nullptr) {
      local_ = inbox_.drain();
    }
    if (local_ == nullptr) {
      return Runtime::PollState::idle;
    }

    constexpr std::size_t kMaximumCommitBatch = 64;
    std::array<CommitAwaiter*, kMaximumCommitBatch> requests{};
    std::array<orchfs_log_transaction*, kMaximumCommitBatch> transactions{};
    std::array<int, kMaximumCommitBatch> errors{};
    std::size_t count = 0;
    while (local_ != nullptr && count < requests.size()) {
      auto* request = local_;
      local_ = request->next_;
      request->next_ = nullptr;
      requests[count] = request;
      transactions[count] = request->take_transaction();
      ++count;
    }
    const int group_error = orchfs_log_transaction_commit_group(
        transactions.data(), count, errors.data());
    if (group_error != 0) {
      for (std::size_t index = 0; index < count; ++index) {
        errors[index] = orchfs_log_transaction_commit(transactions[index]);
      }
    }
    for (std::size_t index = 0; index < count; ++index) {
      requests[index]->complete_on_owner(errors[index]);
    }
    return Runtime::PollState::progress;
  }

  Runtime* runtime_{};
  Runtime::PollRegistration registration_;
  detail::MpscInbox<CommitAwaiter, CommitAwaiter::NextLink> inbox_;
  CommitAwaiter* local_{};
};

}  // namespace

Result<DurabilityMode> parse_durability_mode(
    std::string_view value) noexcept {
  if (value == "posix") {
    return Result<DurabilityMode>::success(DurabilityMode::posix);
  }
  if (value == "strict") {
    return Result<DurabilityMode>::success(DurabilityMode::strict);
  }
  return errno_failure<DurabilityMode>(EINVAL);
}

class KfsCoroutineCore::Impl {
  static constexpr std::size_t kExtentCacheEntries = 8192;
  static constexpr std::size_t kDirectoryCacheEntriesPerWorker = 16;

  struct DirectoryCacheEntry {
    InodeNumber inode{-1};
    std::uint64_t generation{};
    std::shared_ptr<const detail::NamespaceCoordinator::DirectorySnapshot>
        snapshot;
  };

  struct alignas(64) WorkerDirectoryCache {
    std::array<DirectoryCacheEntry, kDirectoryCacheEntriesPerWorker> entries;
  };

 public:
  Impl(Runtime& runtime, DurabilityMode durability, ReadCache read_cache)
      : runtime_(&runtime), device_(runtime), journal_(runtime),
        namespace_(runtime), directory_cache_(runtime.worker_count()),
        read_cache_(std::move(read_cache)), durability_(durability) {}

  [[nodiscard]] bool strict_durability() const noexcept {
    return durability_ == DurabilityMode::strict;
  }

  [[nodiscard]] bool write_durable_on_completion() const noexcept {
    return strict_durability() ||
           device_.write_durability() != DeviceWriteDurability::flush;
  }

  Task<Result<void>> durability_fence() {
    Result<void> result = Result<void>::success();
    if (!strict_durability() &&
        device_.write_durability() == DeviceWriteDurability::flush) {
      auto flushed = co_await device_.flush();
      if (!flushed) {
        result = Result<void>::failure(flushed.error());
      }
    }
    const int metadata_error = orchfs_core_persist_pmem();
    if (metadata_error != 0 && result) {
      result = errno_failure<void>(metadata_error);
    }
    co_return result;
  }

  Task<Result<void>> schedule_inode_owner(InodeNumber inode) {
    if (inode < 0) {
      co_return errno_failure<void>(EINVAL);
    }
    const auto owner = runtime_->owner_for(static_cast<std::uint64_t>(inode));
    // Call schedule_on even when already on owner: it marks this nested frame
    // as owner-pinned for any later contended range handoff.
    co_return co_await runtime_->schedule_on(owner);
  }

  Task<Result<void>> schedule_migration_owner() {
    co_return co_await runtime_->schedule_on(0);
  }

  Result<std::shared_ptr<RangeArbiter>> range_for(InodeNumber inode) {
    return namespace_.data_range(inode);
  }

  void publish(const orchfs_core_inode& inode) noexcept {
    namespace_.publish_snapshot(inode.inode, file_stat(inode));
  }

  void erase_snapshot(InodeNumber inode) noexcept {
    erase_extents(inode);
    namespace_.erase_snapshot(inode);
    namespace_.erase_directory(inode);
  }

  Result<FileStat> cached(InodeNumber inode) const noexcept {
    return namespace_.cached_snapshot(inode);
  }

  DirectoryCacheEntry& directory_cache_entry(
      std::size_t worker, InodeNumber inode) noexcept {
    const auto key = static_cast<std::uint64_t>(inode);
    const std::size_t index =
        static_cast<std::size_t>(detail::fmix64<false>(key)) &
        (kDirectoryCacheEntriesPerWorker - 1U);
    return directory_cache_[worker].entries[index];
  }

  static std::size_t extent_cache_index(InodeNumber inode) noexcept {
    const auto key = static_cast<std::uint64_t>(inode);
    return static_cast<std::size_t>(detail::fmix64<false>(key)) &
           (kExtentCacheEntries - 1U);
  }

  InodeCacheEntry* find_extent_entry(InodeNumber inode,
                                     bool create) noexcept {
    if (inode < 0) {
      return nullptr;
    }
    const std::size_t start = extent_cache_index(inode);
    for (std::size_t probe = 0; probe < kExtentCacheEntries; ++probe) {
      auto& entry = extent_cache_[(start + probe) &
                                  (kExtentCacheEntries - 1U)];
      InodeNumber found = entry.inode.load(std::memory_order_acquire);
      if (found == inode) {
        return &entry;
      }
      if (found != -1) {
        continue;
      }
      if (!create) {
        return nullptr;
      }
      InodeNumber empty = -1;
      if (entry.inode.compare_exchange_strong(
              empty, inode, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        return &entry;
      }
      if (empty == inode) {
        return &entry;
      }
    }
    return nullptr;
  }

  Result<std::shared_ptr<ExtentSnapshot>> build_extent_snapshot(
      InodeNumber inode, const orchfs_core_inode& metadata) {
    if (metadata.size < 0) {
      return errno_failure<std::shared_ptr<ExtentSnapshot>>(EIO);
    }
    try {
      auto snapshot = std::make_shared<ExtentSnapshot>();
      snapshot->file_size = static_cast<std::uint64_t>(metadata.size);
      const std::uint64_t block_count =
          (snapshot->file_size + kBlockSize - 1U) / kBlockSize;
      snapshot->extents.reserve(static_cast<std::size_t>(
          std::min<std::uint64_t>(block_count, 256U)));
      for (std::uint64_t block = 0; block < block_count; ++block) {
        orchfs_core_block mapping{};
        const int error = orchfs_core_query_block(
            inode, static_cast<std::int64_t>(block), &mapping);
        if (error != 0) {
          return errno_failure<std::shared_ptr<ExtentSnapshot>>(error);
        }
        append_extent(snapshot->extents, block, mapping);
      }
      return Result<std::shared_ptr<ExtentSnapshot>>::success(
          std::move(snapshot));
    } catch (const std::bad_alloc&) {
      return errno_failure<std::shared_ptr<ExtentSnapshot>>(ENOMEM);
    }
  }

  std::shared_ptr<const ExtentSnapshot> publish_extent_snapshot(
      InodeCacheEntry* entry,
      std::shared_ptr<ExtentSnapshot> snapshot) noexcept {
    if (entry == nullptr) {
      return std::move(snapshot);
    }
    snapshot->generation =
        entry->next_generation.fetch_add(1, std::memory_order_relaxed);
    std::shared_ptr<const ExtentSnapshot> published = std::move(snapshot);
    entry->snapshot.store(published, std::memory_order_release);
    return published;
  }

  // entry_out receives the inode's cache entry so a caller that needs the
  // entry itself does not probe the table a second time.
  Result<std::shared_ptr<const ExtentSnapshot>> extents_for(
      InodeNumber inode, const orchfs_core_inode& metadata,
      InodeCacheEntry** entry_out = nullptr) {
    auto* entry = find_extent_entry(inode, true);
    if (entry_out != nullptr) {
      *entry_out = entry;
    }
    if (entry != nullptr) {
      auto cached = entry->snapshot.load(std::memory_order_acquire);
      if (cached != nullptr && metadata.size >= 0 &&
          cached->file_size == static_cast<std::uint64_t>(metadata.size)) {
        return Result<std::shared_ptr<const ExtentSnapshot>>::success(
            std::move(cached));
      }
    }
    auto built = build_extent_snapshot(inode, metadata);
    if (!built) {
      return Result<std::shared_ptr<const ExtentSnapshot>>::failure(
          built.error());
    }
    return Result<std::shared_ptr<const ExtentSnapshot>>::success(
        publish_extent_snapshot(entry, std::move(built).value()));
  }

  void refresh_extents(InodeNumber inode) noexcept {
    orchfs_core_inode metadata{};
    if (orchfs_core_snapshot(inode, &metadata) != 0 ||
        metadata.type != ORCHFS_CORE_REGULAR) {
      erase_extents(inode);
      return;
    }
    auto built = build_extent_snapshot(inode, metadata);
    if (!built) {
      erase_extents(inode);
      return;
    }
    (void)publish_extent_snapshot(find_extent_entry(inode, true),
                                  std::move(built).value());
  }

  void refresh_extent_range(InodeNumber inode, std::uint64_t offset,
                            std::uint64_t length) noexcept {
    if (length == 0 || offset > std::numeric_limits<std::uint64_t>::max() -
                                    length) {
      return;
    }
    orchfs_core_inode metadata{};
    if (orchfs_core_snapshot(inode, &metadata) != 0 || metadata.size < 0 ||
        metadata.type != ORCHFS_CORE_REGULAR) {
      erase_extents(inode);
      return;
    }
    const std::uint64_t first_block = offset / kBlockSize;
    const std::uint64_t last_block = (offset + length - 1U) / kBlockSize;
    try {
      std::vector<orchfs_core_block> mappings(
          static_cast<std::size_t>(last_block - first_block + 1U));
      for (std::size_t index = 0; index < mappings.size(); ++index) {
        if (orchfs_core_query_block(
                inode, static_cast<std::int64_t>(first_block + index),
                &mappings[index]) != 0) {
          erase_extents(inode);
          return;
        }
      }
      const auto size = static_cast<std::uint64_t>(metadata.size);
      publish_extent_update(inode, size, size, first_block, mappings);
    } catch (const std::bad_alloc&) {
      erase_extents(inode);
    }
  }

  void publish_extent_update(
      InodeNumber inode, std::uint64_t old_size, std::uint64_t new_size,
      std::uint64_t first_block,
      std::span<const orchfs_core_block> replacements) noexcept {
    auto* entry = find_extent_entry(inode, true);
    if (entry == nullptr) {
      return;
    }
    const auto current = entry->snapshot.load(std::memory_order_acquire);
    if (current == nullptr || current->file_size != old_size ||
        first_block > std::numeric_limits<std::uint64_t>::max() -
                          replacements.size()) {
      refresh_extents(inode);
      return;
    }

    try {
      const std::uint64_t replace_end = first_block + replacements.size();
      const std::uint64_t new_block_count =
          (new_size + kBlockSize - 1U) / kBlockSize;
      auto updated = std::make_shared<ExtentSnapshot>();
      updated->file_size = new_size;
      updated->extents.reserve(
          current->extents.size() + replacements.size() + 2U);

      const auto append_clipped = [&](CachedExtent extent) {
        if (extent.first_block >= new_block_count) {
          return;
        }
        extent.block_count = std::min(
            extent.block_count, new_block_count - extent.first_block);
        append_cached_extent(updated->extents, std::move(extent));
      };
      bool inserted_replacements = replacements.empty();
      const auto insert_replacements = [&] {
        if (inserted_replacements) {
          return;
        }
        for (std::size_t index = 0; index < replacements.size(); ++index) {
          append_clipped(CachedExtent{
              .first_block = first_block + index,
              .block_count = 1,
              .mapping = replacements[index],
          });
        }
        inserted_replacements = true;
      };

      for (const auto& extent : current->extents) {
        const std::uint64_t extent_end =
            extent.first_block + extent.block_count;
        if (replacements.empty() || extent_end <= first_block) {
          append_clipped(extent);
          continue;
        }
        if (extent.first_block >= replace_end) {
          insert_replacements();
          append_clipped(extent);
          continue;
        }
        if (extent.first_block < first_block) {
          auto prefix = extent;
          prefix.block_count = first_block - extent.first_block;
          append_clipped(std::move(prefix));
        }
        insert_replacements();
        if (extent_end > replace_end) {
          auto suffix = extent;
          const std::uint64_t delta = replace_end - extent.first_block;
          suffix.first_block = replace_end;
          suffix.block_count = extent_end - replace_end;
          if (suffix.mapping.type == ORCHFS_CORE_SSD_BLOCK) {
            suffix.mapping.ssd_device_offset +=
                static_cast<std::int64_t>(delta * kBlockSize);
            suffix.mapping.file_block += static_cast<std::int64_t>(delta);
          }
          append_clipped(std::move(suffix));
        }
      }
      insert_replacements();
      (void)publish_extent_snapshot(entry, std::move(updated));
    } catch (const std::bad_alloc&) {
      erase_extents(inode);
    }
  }

  void erase_extents(InodeNumber inode) noexcept {
    auto* entry = find_extent_entry(inode, false);
    if (entry == nullptr) {
      return;
    }
    entry->snapshot.store({}, std::memory_order_release);
    // The same uncertainty that drops the mapping snapshot also invalidates
    // every cached copy of this inode's data, including copies held by other
    // workers when the caller does not run on the inode owner.
    retire_cached_blocks(entry);
  }

  // Retire every cached block of one inode from every shard. Callers on any
  // worker may use it; a shard observes the retirement on its next lookup.
  void retire_cached_blocks(InodeCacheEntry* entry) noexcept {
    if (read_cache_.enabled() && entry != nullptr) {
      entry->data_epoch.fetch_add(1, std::memory_order_acq_rel);
    }
  }

  void invalidate_read_cache(InodeNumber inode) noexcept {
    if (read_cache_.enabled()) {
      retire_cached_blocks(find_extent_entry(inode, false));
    }
  }

  [[nodiscard]] Result<void> attach_device_memory() noexcept {
    const int error = read_cache_.attach_device();
    return error == 0 ? Result<void>::success() : errno_failure<void>(error);
  }

  [[nodiscard]] Result<void> detach_device_memory() noexcept {
    const int error = read_cache_.detach_device();
    return error == 0 ? Result<void>::success() : errno_failure<void>(error);
  }

  [[nodiscard]] std::size_t read_cache_bytes() const noexcept {
    return read_cache_.bytes();
  }

  // The shard that may hold this inode's blocks, or nullptr when no cache is
  // configured or the caller is not the inode owner. Cached inodes are pinned
  // to one owner lane, so a frame running elsewhere must neither read nor
  // mutate their entries.
  [[nodiscard]] ReadCacheShard* read_cache_shard(InodeNumber inode) noexcept {
    if (!read_cache_.enabled() || inode < 0) {
      return nullptr;
    }
    const std::size_t worker = Runtime::current_worker();
    if (worker >= runtime_->worker_count() ||
        worker != runtime_->owner_for(static_cast<std::uint64_t>(inode))) {
      return nullptr;
    }
    return read_cache_.shard(worker);
  }

  Task<Result<void>> release(OpenedNode node) {
    auto state_acquired = co_await namespace_.acquire_inode_state(node.inode);
    if (!state_acquired) {
      co_return Result<void>::failure(state_acquired.error());
    }
    auto state = std::move(state_acquired).value();
    auto disposition = namespace_.release_reference_locked(node.inode);
    Result<void> result = disposition
        ? Result<void>::success()
        : Result<void>::failure(disposition.error());
    if (disposition && disposition.value() ==
                           detail::NamespaceCoordinator::
                               ReleaseDisposition::delete_orphan) {
      auto transaction_result = LogTransaction::create();
      if (!transaction_result) {
        result = Result<void>::failure(transaction_result.error());
      } else {
        auto transaction = std::move(transaction_result).value();
        const int error = transaction->invoke(
            [&] { return orchfs_core_delete_inode(node.inode); });
        result = error == 0
            ? co_await journal_.commit(transaction->release())
            : errno_failure<void>(error);
        if (result) {
          namespace_.finish_orphan_release_locked(node.inode);
          erase_snapshot(node.inode);
        }
      }
    }
    auto released = co_await state.release();
    detail::fold_range_lock_release(result, released);
    co_return result;
  }

  struct NamespaceEntry {
    orchfs_core_inode inode{};
    InodeNumber parent{-1};
    std::uint64_t offset{};
    orchfs_core_dirent entry{};
  };

  struct ParentPath {
    InodeNumber parent{-1};
    std::string name;
  };

  Result<std::vector<std::string>> split_path(std::string_view path) {
    if (path.empty()) {
      return errno_failure<std::vector<std::string>>(ENOENT);
    }
    if (path.find('\0') != std::string_view::npos) {
      return errno_failure<std::vector<std::string>>(EINVAL);
    }
    std::vector<std::string> components;
    try {
      std::size_t cursor = 0;
      while (cursor < path.size()) {
        while (cursor < path.size() && path[cursor] == '/') {
          ++cursor;
        }
        if (cursor == path.size()) {
          break;
        }
        const std::size_t end = path.find('/', cursor);
        const std::size_t length =
            (end == std::string_view::npos ? path.size() : end) - cursor;
        if (length > ORCHFS_CORE_DIRENT_NAME_MAX) {
          return errno_failure<std::vector<std::string>>(ENAMETOOLONG);
        }
        components.emplace_back(path.substr(cursor, length));
        cursor = end == std::string_view::npos ? path.size() : end + 1;
      }
    } catch (const std::bad_alloc&) {
      return errno_failure<std::vector<std::string>>(ENOMEM);
    }
    return Result<std::vector<std::string>>::success(std::move(components));
  }

  Task<Result<std::shared_ptr<const
      detail::NamespaceCoordinator::DirectorySnapshot>>>
  build_directory_snapshot(InodeNumber directory,
                           std::uint64_t byte_size) {
    static_assert(ORCHFS_CORE_DIRENT_NAME_MAX <=
                  kDirectoryRecordNameCapacity);
    repro_trace::Span scan_trace(ORCHFS_TRACE_DIRENT_SCAN);
    constexpr std::size_t kWindowBytes =
        kDirectoryWindowEntries * ORCHFS_CORE_DIRENT_SIZE;
    std::array<std::byte, kWindowBytes> window{};
    std::vector<detail::NamespaceCoordinator::SnapshotDentry> entries;
    std::uint64_t scanned = 0;

    for (std::uint64_t cursor = 0; cursor < byte_size;) {
      const auto length = static_cast<std::size_t>(std::min<std::uint64_t>(
          window.size(), byte_size - cursor));
      auto read = co_await read_unlocked(
          directory, cursor, std::span<std::byte>(window).first(length));
      if (!read) {
        scan_trace.finish(scanned, read.error());
        co_return Result<std::shared_ptr<const
            detail::NamespaceCoordinator::DirectorySnapshot>>::failure(
                read.error());
      }
      if (read.value() != length) {
        scan_trace.finish(scanned, EIO);
        co_return errno_failure<std::shared_ptr<const
            detail::NamespaceCoordinator::DirectorySnapshot>>(EIO);
      }
      for (std::size_t inside = 0; inside < length;
           inside += ORCHFS_CORE_DIRENT_SIZE) {
        ++scanned;
        orchfs_core_dirent entry{};
        std::memcpy(&entry, window.data() + inside, sizeof(entry));
        if (entry.type == 0) {
          continue;
        }
        if (entry.name_length == 0 ||
            entry.name_length > ORCHFS_CORE_DIRENT_NAME_MAX ||
            std::memchr(entry.name, '\0', entry.name_length) != nullptr) {
          scan_trace.finish(scanned, EIO);
          co_return errno_failure<std::shared_ptr<const
              detail::NamespaceCoordinator::DirectorySnapshot>>(EIO);
        }
        detail::NamespaceCoordinator::SnapshotDentry cached{
            .dentry = detail::NamespaceCoordinator::Dentry{
                .inode = entry.inode,
                .offset = cursor + inside,
                .type = entry.type,
            },
            .name_length = entry.name_length,
        };
        std::memcpy(cached.name.data(), entry.name, entry.name_length);
        try {
          entries.push_back(cached);
        } catch (const std::bad_alloc&) {
          scan_trace.finish(scanned, ENOMEM);
          co_return errno_failure<std::shared_ptr<const
              detail::NamespaceCoordinator::DirectorySnapshot>>(ENOMEM);
        }
      }
      cursor += length;
    }

    auto published = namespace_.publish_directory(
        directory, byte_size, std::move(entries));
    scan_trace.finish(scanned, published ? std::error_code{}
                                        : published.error());
    co_return published;
  }

  static Result<DirectoryReadResult> enumerate_directory_snapshot(
      std::uint64_t cursor, std::span<DirectoryRecord> entries,
      std::uint64_t byte_size,
      const detail::NamespaceCoordinator::DirectorySnapshot& snapshot) {
    if (snapshot.byte_size != byte_size) {
      return errno_failure<DirectoryReadResult>(EIO);
    }
    if (entries.empty() || cursor >= byte_size) {
      return Result<DirectoryReadResult>::success(
          DirectoryReadResult{.count = 0, .next_cursor = cursor});
    }

    auto iterator = std::lower_bound(
        snapshot.entries.begin(), snapshot.entries.end(), cursor,
        [](const detail::NamespaceCoordinator::SnapshotDentry& entry,
           std::uint64_t offset) {
          return entry.dentry.offset < offset;
        });
    std::size_t output_count = 0;
    std::uint64_t next_cursor = cursor;
    while (iterator != snapshot.entries.end() &&
           output_count < entries.size()) {
      if (iterator->dentry.offset % ORCHFS_CORE_DIRENT_SIZE != 0 ||
          iterator->dentry.offset > byte_size - ORCHFS_CORE_DIRENT_SIZE ||
          iterator->name_length > iterator->name.size()) {
        return errno_failure<DirectoryReadResult>(EIO);
      }
      const std::uint64_t after =
          iterator->dentry.offset + ORCHFS_CORE_DIRENT_SIZE;
      DirectoryRecord record{
          .inode = static_cast<std::uint64_t>(iterator->dentry.inode),
          .offset = static_cast<std::int64_t>(after),
          .name_length = iterator->name_length,
          .type = iterator->dentry.type,
      };
      std::memcpy(record.name.data(), iterator->name.data(),
                  iterator->name_length);
      entries[output_count++] = record;
      next_cursor = after;
      ++iterator;
    }
    if (iterator == snapshot.entries.end()) {
      next_cursor = byte_size;
    }
    return Result<DirectoryReadResult>::success(DirectoryReadResult{
        .count = output_count,
        .next_cursor = next_cursor,
    });
  }

  Task<Result<NamespaceEntry>> find_child_locked(InodeNumber directory,
                                                  std::string_view name) {
    orchfs_core_inode parent{};
    int error = orchfs_core_snapshot(directory, &parent);
    if (error != 0) {
      co_return errno_failure<NamespaceEntry>(error);
    }
    if (parent.type != ORCHFS_CORE_DIRECTORY) {
      co_return errno_failure<NamespaceEntry>(ENOTDIR);
    }
    if (parent.size < 0 ||
        parent.size % ORCHFS_CORE_DIRENT_SIZE != 0) {
      co_return errno_failure<NamespaceEntry>(EIO);
    }
    const auto byte_size = static_cast<std::uint64_t>(parent.size);
    bool complete = namespace_.directory_complete(directory, byte_size);

    if (const auto cached = namespace_.find_dentry(directory, name)) {
      orchfs_core_inode child{};
      error = orchfs_core_snapshot(cached->inode, &child);
      if (error == 0) {
        orchfs_core_dirent entry{};
        entry.inode = cached->inode;
        entry.offset = static_cast<std::int64_t>(cached->offset);
        entry.name_length = static_cast<std::uint16_t>(name.size());
        entry.type = static_cast<std::uint8_t>(child.type);
        std::memcpy(entry.name, name.data(), name.size());
        co_return Result<NamespaceEntry>::success(NamespaceEntry{
            .inode = child,
            .parent = directory,
            .offset = cached->offset,
            .entry = entry,
        });
      }
      namespace_.invalidate_directory(directory);
      complete = false;
      if (error != ENOENT) {
        co_return errno_failure<NamespaceEntry>(error);
      }
    }
    if (complete) {
      co_return errno_failure<NamespaceEntry>(ENOENT);
    }

    ORCHFS_TRY(snapshot,
               co_await build_directory_snapshot(directory, byte_size));
    const auto located = std::find_if(
        snapshot->entries.begin(), snapshot->entries.end(),
        [name](const auto& entry) { return entry.name_view() == name; });
    if (located == snapshot->entries.end()) {
      co_return errno_failure<NamespaceEntry>(ENOENT);
    }
    orchfs_core_inode child{};
    error = orchfs_core_snapshot(located->dentry.inode, &child);
    if (error != 0) {
      co_return errno_failure<NamespaceEntry>(error);
    }
    orchfs_core_dirent entry{};
    entry.inode = located->dentry.inode;
    entry.offset = static_cast<std::int64_t>(located->dentry.offset);
    entry.name_length = located->name_length;
    entry.type = located->dentry.type;
    std::memcpy(entry.name, located->name.data(), located->name_length);
    co_return Result<NamespaceEntry>::success(NamespaceEntry{
        .inode = child,
        .parent = directory,
        .offset = located->dentry.offset,
        .entry = entry,
    });
  }

  Task<Result<NamespaceEntry>> find_child(InodeNumber directory,
                                           std::string_view name) {
    auto acquired = co_await namespace_.acquire_parent(
        directory, RangeMode::read);
    if (!acquired) {
      co_return Result<NamespaceEntry>::failure(acquired.error());
    }
    auto guard = std::move(acquired).value();
    auto result = co_await find_child_locked(directory, name);
    auto released = co_await guard.release();
    if (!released && result) {
      co_return Result<NamespaceEntry>::failure(released.error());
    }
    co_return result;
  }

  Task<Result<NamespaceEntry>> resolve(
      std::string_view path, std::optional<InodeNumber> relative_to = {}) {
    ORCHFS_TRY(components, split_path(path));
    InodeNumber current =
        !path.empty() && path.front() != '/' && relative_to
            ? *relative_to
            : orchfs_core_root_inode();
    if (current < 0) {
      co_return errno_failure<NamespaceEntry>(EIO);
    }
    NamespaceEntry located{};
    located.inode.inode = current;
    int error = orchfs_core_snapshot(current, &located.inode);
    if (error != 0) {
      co_return errno_failure<NamespaceEntry>(error);
    }
    for (const auto& component : components) {
      if (component == ".") {
        continue;
      }
      ORCHFS_TRY(child, co_await find_child(current, component));
      located = std::move(child);
      current = located.inode.inode;
    }
    co_return Result<NamespaceEntry>::success(std::move(located));
  }

  Task<Result<ParentPath>> resolve_parent(
      std::string_view path, std::optional<InodeNumber> relative_to = {}) {
    ORCHFS_TRY(components, split_path(path));
    if (components.empty()) {
      co_return errno_failure<ParentPath>(EBUSY);
    }
    std::string name = std::move(components.back());
    components.pop_back();
    if (name.empty() || name == "." || name == "..") {
      co_return errno_failure<ParentPath>(EINVAL);
    }
    InodeNumber current =
        !path.empty() && path.front() != '/' && relative_to
            ? *relative_to
            : orchfs_core_root_inode();
    for (const auto& component : components) {
      if (component == ".") {
        continue;
      }
      ORCHFS_TRY(child, co_await find_child(current, component));
      if (child.inode.type != ORCHFS_CORE_DIRECTORY) {
        co_return errno_failure<ParentPath>(ENOTDIR);
      }
      current = child.inode.inode;
    }
    co_return Result<ParentPath>::success(
        ParentPath{.parent = current, .name = std::move(name)});
  }

  Task<Result<void>> write_directory_entry(
      InodeNumber directory, std::uint64_t offset,
      const orchfs_core_dirent& entry,
      LogTransaction* transaction = nullptr) {
    auto bytes = std::as_bytes(std::span(&entry, 1));
    ORCHFS_TRY(written, co_await write_unlocked(
        directory, offset, bytes, false, true, transaction));
    co_return written.bytes == sizeof(entry)
                  ? Result<void>::success()
                  : errno_failure<void>(EIO);
  }

  Task<Result<std::uint64_t>> free_directory_slot(InodeNumber directory) {
    orchfs_core_inode snapshot{};
    const int error = orchfs_core_snapshot(directory, &snapshot);
    if (error != 0) {
      co_return errno_failure<std::uint64_t>(error);
    }
    if (snapshot.type != ORCHFS_CORE_DIRECTORY || snapshot.size < 0 ||
        snapshot.size % ORCHFS_CORE_DIRENT_SIZE != 0) {
      co_return errno_failure<std::uint64_t>(ENOTDIR);
    }
    std::array<std::byte, ORCHFS_CORE_DIRENT_SIZE> bytes{};
    for (std::uint64_t cursor = 2 * ORCHFS_CORE_DIRENT_SIZE;
         cursor < static_cast<std::uint64_t>(snapshot.size);
         cursor += ORCHFS_CORE_DIRENT_SIZE) {
      ORCHFS_TRYV(co_await read_unlocked(directory, cursor, bytes));
      orchfs_core_dirent entry{};
      std::memcpy(&entry, bytes.data(), sizeof(entry));
      if (entry.type == 0) {
        co_return Result<std::uint64_t>::success(cursor);
      }
    }
    co_return Result<std::uint64_t>::success(
        static_cast<std::uint64_t>(snapshot.size));
  }

  Task<Result<NamespaceEntry>> create_node_locked(
      InodeNumber parent, std::string name, int type, std::uint32_t mode) {
    auto existing = co_await find_child_locked(parent, name);
    if (existing) {
      co_return errno_failure<NamespaceEntry>(EEXIST);
    }
    if (existing.error().value() != ENOENT) {
      co_return Result<NamespaceEntry>::failure(existing.error());
    }

    // Cached readers do not enter the inode-owner range arbiter. Publish the
    // miss while this caller already owns the parent's write range, before
    // the first namespace mutation can become visible.
    namespace_.invalidate_directory(parent);
    ORCHFS_TRY(transaction, LogTransaction::create());

    orchfs_core_inode inode{};
    int error = transaction->invoke(
        [&] { return orchfs_core_create_inode(type, mode, &inode); });
    if (error != 0) {
      co_return errno_failure<NamespaceEntry>(error);
    }
    if (type == ORCHFS_CORE_DIRECTORY) {
      std::array<orchfs_core_dirent, 2> initial{};
      initial[0].inode = inode.inode;
      initial[0].offset = 0;
      initial[0].name_length = 1;
      initial[0].type = ORCHFS_CORE_DIRECTORY;
      std::memcpy(initial[0].name, ".", 1);
      initial[1].inode = parent;
      initial[1].offset = ORCHFS_CORE_DIRENT_SIZE;
      initial[1].name_length = 2;
      initial[1].type = ORCHFS_CORE_DIRECTORY;
      std::memcpy(initial[1].name, "..", 2);
      ORCHFS_TRY(initialized, co_await write_unlocked(
          inode.inode, 0, std::as_bytes(std::span(initial)), false, true,
          transaction.get()));
      if (initialized.bytes != sizeof(initial)) {
        co_return errno_failure<NamespaceEntry>(EIO);
      }
    }

    ORCHFS_TRY(slot, co_await free_directory_slot(parent));
    orchfs_core_dirent entry{};
    entry.inode = inode.inode;
    entry.offset = static_cast<std::int64_t>(slot);
    entry.name_length = static_cast<std::uint16_t>(name.size());
    entry.type = static_cast<std::uint8_t>(type);
    std::memcpy(entry.name, name.data(), name.size());
    ORCHFS_TRYV(co_await write_directory_entry(
        parent, slot, entry, transaction.get()));
    ORCHFS_TRYV(co_await journal_.commit(transaction->release()));
    (void)orchfs_core_snapshot(inode.inode, &inode);
    orchfs_core_inode parent_snapshot{};
    const bool parent_valid =
        orchfs_core_snapshot(parent, &parent_snapshot) == 0 &&
        parent_snapshot.type == ORCHFS_CORE_DIRECTORY &&
        parent_snapshot.size >= 0 &&
        parent_snapshot.size % ORCHFS_CORE_DIRENT_SIZE == 0;
    if (parent_valid) {
      namespace_.cache_dentry(
          parent, name,
          detail::NamespaceCoordinator::Dentry{
              .inode = inode.inode,
              .offset = slot,
              .type = static_cast<std::uint8_t>(type),
          },
          static_cast<std::uint64_t>(parent_snapshot.size));
    } else {
      namespace_.invalidate_directory(parent);
    }
    if (type == ORCHFS_CORE_DIRECTORY) {
      constexpr std::uint64_t kInitialDirectoryBytes =
          2U * ORCHFS_CORE_DIRENT_SIZE;
      const bool dot_cached = namespace_.cache_dentry(
          inode.inode, ".",
          detail::NamespaceCoordinator::Dentry{
              .inode = inode.inode,
              .offset = 0,
              .type = ORCHFS_CORE_DIRECTORY,
          },
          kInitialDirectoryBytes);
      const bool dotdot_cached = namespace_.cache_dentry(
          inode.inode, "..",
          detail::NamespaceCoordinator::Dentry{
              .inode = parent,
              .offset = ORCHFS_CORE_DIRENT_SIZE,
              .type = ORCHFS_CORE_DIRECTORY,
          },
          kInitialDirectoryBytes);
      if (dot_cached && dotdot_cached) {
        namespace_.mark_directory_complete(
            inode.inode, kInitialDirectoryBytes);
      }
    }
    publish(inode);
    if (parent_valid) {
      publish(parent_snapshot);
    }
    co_return Result<NamespaceEntry>::success(NamespaceEntry{
        .inode = inode,
        .parent = parent,
        .offset = slot,
        .entry = entry,
    });
  }

  Task<Result<OpenedNode>> finish_open_locked(
      NamespaceEntry located, int flags, bool created) {
    if (!created && (flags & O_CREAT) != 0 && (flags & O_EXCL) != 0) {
      co_return errno_failure<OpenedNode>(EEXIST);
    }
    if ((flags & O_DIRECTORY) != 0 &&
        located.inode.type != ORCHFS_CORE_DIRECTORY) {
      co_return errno_failure<OpenedNode>(ENOTDIR);
    }
    if ((flags & O_TRUNC) != 0) {
      if (located.inode.type != ORCHFS_CORE_REGULAR) {
        co_return errno_failure<OpenedNode>(EISDIR);
      }
      if ((flags & O_ACCMODE) == O_RDONLY) {
        co_return errno_failure<OpenedNode>(EINVAL);
      }
      ORCHFS_TRY(range, range_for(located.inode.inode));
      ORCHFS_TRY(range_permit, co_await range->acquire(
          0, kWholeFile, RangeMode::write));
      const std::uint64_t old_extent_size = located.inode.size > 0
          ? static_cast<std::uint64_t>(located.inode.size)
          : 0;
      auto transaction_result = LogTransaction::create();
      if (!transaction_result) {
        auto released = co_await range_permit.release();
        (void)released;
        co_return Result<OpenedNode>::failure(transaction_result.error());
      }
      auto transaction = std::move(transaction_result).value();
      const int error = transaction->invoke([&] {
        return orchfs_core_set_size(located.inode.inode, 0);
      });
      Result<void> committed = error == 0
          ? co_await journal_.commit(transaction->release())
          : errno_failure<void>(error);
      // O_TRUNC runs under the parent's locks, so it may execute on a worker
      // that owns neither the file nor the shard holding its blocks. Retire
      // before the permit so no reader can observe the new size against the
      // pre-truncate blocks.
      invalidate_read_cache(located.inode.inode);
      auto released = co_await range_permit.release();
      if (error != 0) {
        co_return errno_failure<OpenedNode>(error);
      }
      if (!committed) {
        co_return Result<OpenedNode>::failure(committed.error());
      }
      if (!released) {
        co_return Result<OpenedNode>::failure(released.error());
      }
      if (orchfs_core_snapshot(located.inode.inode,
                               &located.inode) == 0 &&
          located.inode.size >= 0) {
        publish_extent_update(
            located.inode.inode, old_extent_size,
            static_cast<std::uint64_t>(located.inode.size), 0, {});
      } else {
        erase_extents(located.inode.inode);
      }
    }
    publish(located.inode);
    const auto node = opened_node(located.inode);
    if (node.type == NodeType::unknown) {
      co_return errno_failure<OpenedNode>(EIO);
    }
    auto state_acquired = co_await namespace_.acquire_inode_state(node.inode);
    if (!state_acquired) {
      co_return Result<OpenedNode>::failure(state_acquired.error());
    }
    auto state = std::move(state_acquired).value();
    auto retained = namespace_.retain_locked(node.inode);
    auto state_released = co_await state.release();
    if (!retained) {
      co_return Result<OpenedNode>::failure(retained.error());
    }
    if (!state_released) {
      auto dropped = co_await release(node);
      (void)dropped;
      co_return Result<OpenedNode>::failure(state_released.error());
    }
    co_return Result<OpenedNode>::success(node);
  }

  Task<Result<OpenedNode>> open_child_locked(
      InodeNumber parent, std::string name, int flags, std::uint32_t mode) {
    auto located = co_await find_child_locked(parent, name);
    bool created = false;
    if (!located) {
      if (located.error().value() != ENOENT || (flags & O_CREAT) == 0) {
        co_return Result<OpenedNode>::failure(located.error());
      }
      located = co_await create_node_locked(
          parent, std::move(name), ORCHFS_CORE_REGULAR, mode);
      if (!located) {
        co_return Result<OpenedNode>::failure(located.error());
      }
      created = true;
    }
    co_return co_await finish_open_locked(
        std::move(located).value(), flags, created);
  }

  Task<Result<OpenedNode>> open_path(
      std::string_view path, int flags, std::uint32_t mode,
      std::optional<InodeNumber> relative_to = {}) {
    ORCHFS_TRY(components, split_path(path));
    const bool self = components.empty() ||
        std::all_of(components.begin(), components.end(),
                    [](const std::string& component) {
                      return component == ".";
                    });
    if (self) {
      const InodeNumber inode =
          !path.empty() && path.front() != '/' && relative_to
              ? *relative_to
              : orchfs_core_root_inode();
      auto acquired = co_await namespace_.acquire_parent(
          inode, RangeMode::read);
      if (!acquired) {
        co_return Result<OpenedNode>::failure(acquired.error());
      }
      auto guard = std::move(acquired).value();
      orchfs_core_inode snapshot{};
      const int error = orchfs_core_snapshot(inode, &snapshot);
      auto result = error == 0
          ? co_await finish_open_locked(
                NamespaceEntry{.inode = snapshot}, flags, false)
          : errno_failure<OpenedNode>(error);
      auto released = co_await guard.release();
      if (!released && result) {
        auto dropped = co_await release(result.value());
        (void)dropped;
        co_return Result<OpenedNode>::failure(released.error());
      }
      co_return result;
    }

    if (components.back() == "..") {
      auto located = co_await resolve(path, relative_to);
      if (!located) {
        co_return Result<OpenedNode>::failure(located.error());
      }
      auto acquired = co_await namespace_.acquire_parent(
          located.value().inode.inode, RangeMode::read);
      if (!acquired) {
        co_return Result<OpenedNode>::failure(acquired.error());
      }
      auto guard = std::move(acquired).value();
      const int error = orchfs_core_snapshot(
          located.value().inode.inode, &located.value().inode);
      auto result = error == 0
          ? co_await finish_open_locked(
                std::move(located).value(), flags, false)
          : errno_failure<OpenedNode>(error);
      auto released = co_await guard.release();
      if (!released && result) {
        auto dropped = co_await release(result.value());
        (void)dropped;
        co_return Result<OpenedNode>::failure(released.error());
      }
      co_return result;
    }

    ORCHFS_TRY(parent, co_await resolve_parent(path, relative_to));
    const RangeMode lock_mode = (flags & O_CREAT) != 0
        ? RangeMode::write
        : RangeMode::read;
    auto acquired = co_await namespace_.acquire_parent(
        parent.parent, lock_mode);
    if (!acquired) {
      co_return Result<OpenedNode>::failure(acquired.error());
    }
    auto guard = std::move(acquired).value();
    auto result = co_await open_child_locked(
        parent.parent, std::move(parent.name), flags, mode);
    auto released = co_await guard.release();
    if (!released && result) {
      auto dropped = co_await release(result.value());
      (void)dropped;
      co_return Result<OpenedNode>::failure(released.error());
    }
    co_return result;
  }

  Task<Result<bool>> directory_empty_locked(InodeNumber inode) {
    orchfs_core_inode snapshot{};
    const int error = orchfs_core_snapshot(inode, &snapshot);
    if (error != 0) {
      co_return errno_failure<bool>(error);
    }
    if (snapshot.type != ORCHFS_CORE_DIRECTORY || snapshot.size < 0 ||
        snapshot.size % ORCHFS_CORE_DIRENT_SIZE != 0) {
      co_return errno_failure<bool>(ENOTDIR);
    }
    std::array<std::byte, ORCHFS_CORE_DIRENT_SIZE> bytes{};
    for (std::uint64_t cursor = 2 * ORCHFS_CORE_DIRENT_SIZE;
         cursor < static_cast<std::uint64_t>(snapshot.size);
         cursor += ORCHFS_CORE_DIRENT_SIZE) {
      ORCHFS_TRYV(co_await read_unlocked(inode, cursor, bytes));
      orchfs_core_dirent entry{};
      std::memcpy(&entry, bytes.data(), sizeof(entry));
      if (entry.type != 0) {
        co_return Result<bool>::success(false);
      }
    }
    co_return Result<bool>::success(true);
  }

  Task<Result<bool>> directory_empty(InodeNumber inode) {
    auto acquired = co_await namespace_.acquire_parent(
        inode, RangeMode::read);
    if (!acquired) {
      co_return Result<bool>::failure(acquired.error());
    }
    auto guard = std::move(acquired).value();
    auto result = co_await directory_empty_locked(inode);
    auto released = co_await guard.release();
    if (!released && result) {
      co_return Result<bool>::failure(released.error());
    }
    co_return result;
  }

  Task<Result<void>> remove_child_locked(
      InodeNumber parent, std::string_view name, int expected_type,
      std::optional<InodeNumber> expected_inode = {}) {
    auto child_result = co_await find_child_locked(parent, name);
    if (!child_result) {
      co_return Result<void>::failure(child_result.error());
    }
    auto child = std::move(child_result).value();
    if (expected_inode && child.inode.inode != *expected_inode) {
      co_return errno_failure<void>(EAGAIN);
    }
    if (child.inode.inode == orchfs_core_root_inode()) {
      co_return errno_failure<void>(EBUSY);
    }
    if (child.inode.type != expected_type) {
      co_return errno_failure<void>(
          expected_type == ORCHFS_CORE_DIRECTORY ? ENOTDIR : EISDIR);
    }
    if (expected_type == ORCHFS_CORE_DIRECTORY) {
      ORCHFS_TRY(empty, co_await directory_empty_locked(child.inode.inode));
      if (!empty) {
        co_return errno_failure<void>(ENOTEMPTY);
      }
    }

    // Force overlapping enumerations through the cold path, which will wait
    // behind the parent write range, before changing the directory entry.
    namespace_.invalidate_directory(parent);
    auto state_acquired = co_await namespace_.acquire_inode_state(
        child.inode.inode);
    if (!state_acquired) {
      co_return Result<void>::failure(state_acquired.error());
    }
    auto state = std::move(state_acquired).value();
    child.entry.type = 0;
    Result<void> result = Result<void>::success();
    bool defer_delete = false;
    auto transaction_result = LogTransaction::create();
    if (!transaction_result) {
      result = Result<void>::failure(transaction_result.error());
    } else {
      auto transaction = std::move(transaction_result).value();
      auto deferred = namespace_.mark_orphan_if_open_locked(
          child.inode.inode);
      if (!deferred) {
        result = Result<void>::failure(deferred.error());
      } else {
        defer_delete = deferred.value();
      }
      if (result && defer_delete) {
        const int error = transaction->invoke([&] {
          return orchfs_core_set_orphan(child.inode.inode, 1);
        });
        if (error != 0) {
          namespace_.rollback_orphan_locked(child.inode.inode);
          result = errno_failure<void>(error);
        }
      }
      if (result) {
        auto removed = co_await write_directory_entry(
            child.parent, child.offset, child.entry, transaction.get());
        if (!removed) {
          result = Result<void>::failure(removed.error());
        }
      }
      if (result && !defer_delete) {
        const int error = transaction->invoke([&] {
          return orchfs_core_delete_inode(child.inode.inode);
        });
        if (error != 0) {
          result = errno_failure<void>(error);
        }
      }
      if (result) {
        result = co_await journal_.commit(transaction->release());
      }
      if (!result && defer_delete) {
        namespace_.rollback_orphan_locked(child.inode.inode);
      }
    }
    if (result) {
      if (!defer_delete) {
        namespace_.erase_inode_state_locked(child.inode.inode);
        erase_snapshot(child.inode.inode);
      }
      orchfs_core_inode parent_snapshot{};
      if (orchfs_core_snapshot(child.parent, &parent_snapshot) == 0 &&
          parent_snapshot.type == ORCHFS_CORE_DIRECTORY &&
          parent_snapshot.size >= 0 &&
          parent_snapshot.size % ORCHFS_CORE_DIRENT_SIZE == 0) {
        namespace_.erase_dentry(
            parent, name,
            static_cast<std::uint64_t>(parent_snapshot.size));
        publish(parent_snapshot);
      } else {
        namespace_.invalidate_directory(parent);
      }
    }
    auto state_released = co_await state.release();
    detail::fold_range_lock_release(result, state_released);
    co_return result;
  }

  Task<Result<void>> remove_path(std::string_view path, int expected_type) {
    std::optional<detail::NamespaceCoordinator::LockSet> topology;
    if (expected_type == ORCHFS_CORE_DIRECTORY) {
      auto acquired = co_await namespace_.acquire_topology_change();
      if (!acquired) {
        co_return Result<void>::failure(acquired.error());
      }
      topology.emplace(std::move(acquired).value());
    }
    auto parent = co_await resolve_parent(path);
    if (!parent) {
      if (topology) {
        auto released = co_await topology->release();
        (void)released;
      }
      co_return Result<void>::failure(parent.error());
    }
    if (expected_type == ORCHFS_CORE_DIRECTORY) {
      auto child = co_await find_child(
          parent.value().parent, parent.value().name);
      if (!child) {
        auto topology_released = co_await topology->release();
        (void)topology_released;
        co_return Result<void>::failure(child.error());
      }
      const InodeNumber expected_inode = child.value().inode.inode;
      const std::array directories{
          parent.value().parent, expected_inode};
      auto acquired = co_await namespace_.acquire_directory_set(directories);
      if (!acquired) {
        auto topology_released = co_await topology->release();
        (void)topology_released;
        co_return Result<void>::failure(acquired.error());
      }
      auto guard = std::move(acquired).value();
      auto result = co_await remove_child_locked(
          parent.value().parent, parent.value().name, expected_type,
          expected_inode);
      auto released = co_await guard.release();
      detail::fold_range_lock_release(result, released);
      auto topology_released = co_await topology->release();
      detail::fold_range_lock_release(result, topology_released);
      co_return result;
    }

    auto acquired = co_await namespace_.acquire_parent(
        parent.value().parent, RangeMode::write);
    if (!acquired) {
      co_return Result<void>::failure(acquired.error());
    }
    auto guard = std::move(acquired).value();
    auto result = co_await remove_child_locked(
        parent.value().parent, parent.value().name, expected_type);
    auto released = co_await guard.release();
    detail::fold_range_lock_release(result, released);
    co_return result;
  }

  Task<Result<bool>> parent_is_below(InodeNumber parent,
                                     InodeNumber possible_ancestor) {
    std::unordered_set<InodeNumber> visited;
    InodeNumber current = parent;
    while (true) {
      if (current == possible_ancestor) {
        co_return Result<bool>::success(true);
      }
      if (current == orchfs_core_root_inode()) {
        co_return Result<bool>::success(false);
      }
      try {
        if (!visited.insert(current).second) {
          co_return errno_failure<bool>(EIO);
        }
      } catch (const std::bad_alloc&) {
        co_return errno_failure<bool>(ENOMEM);
      }
      auto parent_entry_result = co_await find_child(current, "..");
      if (!parent_entry_result) {
        co_return Result<bool>::failure(parent_entry_result.error());
      }
      auto parent_entry = std::move(parent_entry_result).value();
      if (parent_entry.inode.type != ORCHFS_CORE_DIRECTORY ||
          parent_entry.inode.inode == current) {
        co_return errno_failure<bool>(EIO);
      }
      current = parent_entry.inode.inode;
    }
  }

  Task<Result<void>> commit_rename_locked(
      const ParentPath& old_parent, const ParentPath& new_parent,
      NamespaceEntry source, std::optional<NamespaceEntry> destination,
      std::optional<NamespaceEntry> dotdot,
      std::uint64_t destination_slot) {
    // A rename updates up to three cached directories in separate steps.
    // Invalidate all of them while their ordered write ranges are held so a
    // cached reader cannot retain a non-linearizable intermediate snapshot.
    namespace_.invalidate_directory(old_parent.parent);
    if (new_parent.parent != old_parent.parent) {
      namespace_.invalidate_directory(new_parent.parent);
    }
    if (dotdot) {
      namespace_.invalidate_directory(source.inode.inode);
    }
    ORCHFS_TRY(transaction, LogTransaction::create());
    bool staged_orphan = false;
    InodeNumber replaced_inode = -1;
    if (destination) {
      replaced_inode = destination->inode.inode;
      ORCHFS_TRY(defer_delete,
                 namespace_.mark_orphan_if_open_locked(replaced_inode));
      staged_orphan = defer_delete;
      if (defer_delete) {
        const int error = transaction->invoke(
            [&] { return orchfs_core_set_orphan(replaced_inode, 1); });
        if (error != 0) {
          namespace_.rollback_orphan_locked(replaced_inode);
          co_return errno_failure<void>(error);
        }
      } else {
        const int error = transaction->invoke(
            [&] { return orchfs_core_delete_inode(replaced_inode); });
        if (error != 0) {
          co_return errno_failure<void>(error);
        }
      }
    }

    orchfs_core_dirent replacement = source.entry;
    replacement.offset = static_cast<std::int64_t>(destination_slot);
    replacement.name_length =
        static_cast<std::uint16_t>(new_parent.name.size());
    std::memset(replacement.name, 0, sizeof(replacement.name));
    std::memcpy(replacement.name, new_parent.name.data(),
                new_parent.name.size());
    auto written = co_await write_directory_entry(
        new_parent.parent, destination_slot, replacement, transaction.get());
    if (!written) {
      if (staged_orphan) {
        namespace_.rollback_orphan_locked(replaced_inode);
      }
      co_return written;
    }

    if (new_parent.parent != source.parent ||
        destination_slot != source.offset) {
      orchfs_core_dirent removed{};
      removed.offset = static_cast<std::int64_t>(source.offset);
      written = co_await write_directory_entry(
          source.parent, source.offset, removed, transaction.get());
      if (!written) {
        if (staged_orphan) {
          namespace_.rollback_orphan_locked(replaced_inode);
        }
        co_return written;
      }
    }
    if (dotdot) {
      dotdot->entry.inode = new_parent.parent;
      written = co_await write_directory_entry(
          source.inode.inode, dotdot->offset, dotdot->entry,
          transaction.get());
      if (!written) {
        if (staged_orphan) {
          namespace_.rollback_orphan_locked(replaced_inode);
        }
        co_return written;
      }
    }

    auto committed = co_await journal_.commit(transaction->release());
    if (!committed) {
      if (staged_orphan) {
        namespace_.rollback_orphan_locked(replaced_inode);
      }
      co_return committed;
    }
    if (destination && !staged_orphan) {
      namespace_.erase_inode_state_locked(replaced_inode);
      erase_snapshot(replaced_inode);
    }

    orchfs_core_inode old_parent_snapshot{};
    const bool old_parent_valid =
        orchfs_core_snapshot(old_parent.parent, &old_parent_snapshot) == 0 &&
        old_parent_snapshot.type == ORCHFS_CORE_DIRECTORY &&
        old_parent_snapshot.size >= 0 &&
        old_parent_snapshot.size % ORCHFS_CORE_DIRENT_SIZE == 0;
    orchfs_core_inode new_parent_snapshot = old_parent_snapshot;
    const bool new_parent_valid = old_parent.parent == new_parent.parent
        ? old_parent_valid
        : orchfs_core_snapshot(new_parent.parent, &new_parent_snapshot) == 0 &&
              new_parent_snapshot.type == ORCHFS_CORE_DIRECTORY &&
              new_parent_snapshot.size >= 0 &&
              new_parent_snapshot.size % ORCHFS_CORE_DIRENT_SIZE == 0;
    if (old_parent_valid) {
      namespace_.erase_dentry(
          old_parent.parent, old_parent.name,
          static_cast<std::uint64_t>(old_parent_snapshot.size));
    } else {
      namespace_.invalidate_directory(old_parent.parent);
    }
    if (new_parent_valid) {
      namespace_.cache_dentry(
          new_parent.parent, new_parent.name,
          detail::NamespaceCoordinator::Dentry{
              .inode = source.inode.inode,
              .offset = destination_slot,
              .type = source.entry.type,
          },
          static_cast<std::uint64_t>(new_parent_snapshot.size));
    } else {
      namespace_.invalidate_directory(new_parent.parent);
    }
    if (dotdot) {
      orchfs_core_inode moved_directory{};
      if (orchfs_core_snapshot(source.inode.inode, &moved_directory) == 0 &&
          moved_directory.type == ORCHFS_CORE_DIRECTORY &&
          moved_directory.size >= 0 &&
          moved_directory.size % ORCHFS_CORE_DIRENT_SIZE == 0) {
        namespace_.cache_dentry(
            source.inode.inode, "..",
            detail::NamespaceCoordinator::Dentry{
                .inode = new_parent.parent,
                .offset = dotdot->offset,
                .type = ORCHFS_CORE_DIRECTORY,
            },
            static_cast<std::uint64_t>(moved_directory.size));
      } else {
        namespace_.invalidate_directory(source.inode.inode);
      }
    }
    publish(source.inode);
    if (old_parent_valid) {
      publish(old_parent_snapshot);
    }
    if (new_parent.parent != source.parent && new_parent_valid) {
      publish(new_parent_snapshot);
    }
    co_return Result<void>::success();
  }

  Task<Result<void>> rename_locked(const ParentPath& old_parent,
                                   const ParentPath& new_parent,
                                   const NamespaceEntry& expected_source,
                                   const std::optional<NamespaceEntry>&
                                       expected_destination) {
    auto source_result = co_await find_child_locked(
        old_parent.parent, old_parent.name);
    if (!source_result) {
      co_return Result<void>::failure(source_result.error());
    }
    auto source = std::move(source_result).value();
    if (source.inode.inode != expected_source.inode.inode ||
        source.inode.type != expected_source.inode.type) {
      co_return errno_failure<void>(EAGAIN);
    }
    if (source.inode.inode == orchfs_core_root_inode()) {
      co_return errno_failure<void>(EBUSY);
    }
    if (old_parent.parent == new_parent.parent &&
        old_parent.name == new_parent.name) {
      co_return Result<void>::success();
    }

    std::optional<NamespaceEntry> destination;
    auto found_destination = co_await find_child_locked(
        new_parent.parent, new_parent.name);
    if (found_destination) {
      destination.emplace(std::move(found_destination).value());
    } else if (found_destination.error().value() != ENOENT) {
      co_return Result<void>::failure(found_destination.error());
    }
    if (destination.has_value() != expected_destination.has_value() ||
        (destination &&
         (destination->inode.inode != expected_destination->inode.inode ||
          destination->inode.type != expected_destination->inode.type))) {
      co_return errno_failure<void>(EAGAIN);
    }
    if (destination && destination->inode.inode == source.inode.inode) {
      co_return Result<void>::success();
    }
    if (destination) {
      if (source.inode.type == ORCHFS_CORE_DIRECTORY &&
          destination->inode.type != ORCHFS_CORE_DIRECTORY) {
        co_return errno_failure<void>(ENOTDIR);
      }
      if (source.inode.type != ORCHFS_CORE_DIRECTORY &&
          destination->inode.type == ORCHFS_CORE_DIRECTORY) {
        co_return errno_failure<void>(EISDIR);
      }
      if (destination->inode.type == ORCHFS_CORE_DIRECTORY) {
        ORCHFS_TRY(empty,
                   co_await directory_empty_locked(destination->inode.inode));
        if (!empty) {
          co_return errno_failure<void>(ENOTEMPTY);
        }
      }
    }

    std::optional<NamespaceEntry> dotdot;
    if (source.inode.type == ORCHFS_CORE_DIRECTORY &&
        source.parent != new_parent.parent) {
      ORCHFS_TRY(parent_entry,
                 co_await find_child_locked(source.inode.inode, ".."));
      dotdot.emplace(std::move(parent_entry));
    }

    std::uint64_t destination_slot = source.offset;
    if (destination) {
      destination_slot = destination->offset;
    } else if (source.parent != new_parent.parent) {
      ORCHFS_TRY(slot, co_await free_directory_slot(new_parent.parent));
      destination_slot = slot;
    }

    std::optional<detail::NamespaceCoordinator::LockSet> destination_state;
    if (destination) {
      auto acquired = co_await namespace_.acquire_inode_state(
          destination->inode.inode);
      if (!acquired) {
        co_return Result<void>::failure(acquired.error());
      }
      destination_state.emplace(std::move(acquired).value());
    }
    auto result = co_await commit_rename_locked(
        old_parent, new_parent, std::move(source), destination,
        std::move(dotdot), destination_slot);
    if (destination_state) {
      auto released = co_await destination_state->release();
      detail::fold_range_lock_release(result, released);
    }
    co_return result;
  }

  Task<Result<void>> rename_path(std::string_view old_path,
                                 std::string_view new_path) {
    bool topology_required = false;
    for (unsigned attempt = 0; attempt != 8; ++attempt) {
      std::optional<detail::NamespaceCoordinator::LockSet> topology;
      if (topology_required) {
        auto acquired = co_await namespace_.acquire_topology_change();
        if (!acquired) {
          co_return Result<void>::failure(acquired.error());
        }
        topology.emplace(std::move(acquired).value());
      }

      auto old_parent = co_await resolve_parent(old_path);
      if (!old_parent) {
        if (topology) {
          auto released = co_await topology->release();
          (void)released;
        }
        co_return Result<void>::failure(old_parent.error());
      }
      auto new_parent = co_await resolve_parent(new_path);
      if (!new_parent) {
        if (topology) {
          auto released = co_await topology->release();
          (void)released;
        }
        co_return Result<void>::failure(new_parent.error());
      }

      auto found_source = co_await find_child(
          old_parent.value().parent, old_parent.value().name);
      if (!found_source) {
        if (topology) {
          auto released = co_await topology->release();
          (void)released;
        }
        co_return Result<void>::failure(found_source.error());
      }
      auto expected_source = std::move(found_source).value();
      if (expected_source.inode.type == ORCHFS_CORE_DIRECTORY &&
          !topology) {
        topology_required = true;
        continue;
      }

      std::optional<NamespaceEntry> expected_destination;
      auto found_destination = co_await find_child(
          new_parent.value().parent, new_parent.value().name);
      if (found_destination) {
        expected_destination.emplace(
            std::move(found_destination).value());
      } else if (found_destination.error().value() != ENOENT) {
        if (topology) {
          auto released = co_await topology->release();
          (void)released;
        }
        co_return Result<void>::failure(found_destination.error());
      }

      if (expected_source.inode.type == ORCHFS_CORE_DIRECTORY &&
          old_parent.value().parent != new_parent.value().parent) {
        auto cycle = co_await parent_is_below(
            new_parent.value().parent, expected_source.inode.inode);
        if (!cycle || cycle.value()) {
          Result<void> result = cycle
              ? errno_failure<void>(EINVAL)
              : Result<void>::failure(cycle.error());
          auto topology_released = co_await topology->release();
          detail::fold_range_lock_release(result, topology_released);
          co_return result;
        }
      }

      std::array<InodeNumber, 4> directories{};
      std::size_t directory_count = 0;
      directories[directory_count++] = old_parent.value().parent;
      directories[directory_count++] = new_parent.value().parent;
      if (expected_source.inode.type == ORCHFS_CORE_DIRECTORY) {
        directories[directory_count++] = expected_source.inode.inode;
      }
      if (expected_destination &&
          expected_destination->inode.type == ORCHFS_CORE_DIRECTORY) {
        directories[directory_count++] =
            expected_destination->inode.inode;
      }

      auto acquired = directory_count == 2
          ? co_await namespace_.acquire_rename_parents(
                directories[0], directories[1])
          : co_await namespace_.acquire_directory_set(
                std::span<const InodeNumber>(directories.data(),
                                             directory_count));
      if (!acquired) {
        if (topology) {
          auto released = co_await topology->release();
          (void)released;
        }
        co_return Result<void>::failure(acquired.error());
      }
      auto guard = std::move(acquired).value();
      auto result = co_await rename_locked(
          old_parent.value(), new_parent.value(), expected_source,
          expected_destination);
      auto released = co_await guard.release();
      const bool directories_released = static_cast<bool>(released);
      detail::fold_range_lock_release(result, released);
      bool topology_released = true;
      if (topology) {
        auto released_topology = co_await topology->release();
        topology_released = static_cast<bool>(released_topology);
        detail::fold_range_lock_release(result, released_topology);
      }
      if (!result && result.error().value() == EAGAIN &&
          directories_released && topology_released) {
        topology_required = false;
        continue;
      }
      co_return result;
    }
    co_return errno_failure<void>(EAGAIN);
  }

  Task<Result<std::size_t>> read_unlocked(
      InodeNumber inode, std::uint64_t offset,
      std::span<std::byte> destination) {
    orchfs_core_inode snapshot{};
    int error = orchfs_core_snapshot(inode, &snapshot);
    if (error != 0) {
      co_return errno_failure<std::size_t>(error);
    }
    if (snapshot.type != ORCHFS_CORE_REGULAR &&
        snapshot.type != ORCHFS_CORE_DIRECTORY) {
      co_return errno_failure<std::size_t>(EIO);
    }
    if (snapshot.size < 0) {
      co_return errno_failure<std::size_t>(EIO);
    }
    if (offset >= static_cast<std::uint64_t>(snapshot.size) ||
        destination.empty()) {
      co_return Result<std::size_t>::success(0);
    }
    const std::size_t length = static_cast<std::size_t>(std::min<std::uint64_t>(
        destination.size(), static_cast<std::uint64_t>(snapshot.size) - offset));

    std::shared_ptr<const ExtentSnapshot> extent_snapshot;
    InodeCacheEntry* cache_entry = nullptr;
    if (snapshot.type == ORCHFS_CORE_REGULAR) {
      ORCHFS_TRY(cached_extents, extents_for(inode, snapshot, &cache_entry));
      extent_snapshot = std::move(cached_extents);
    }

    // Directories keep their own snapshot cache and PMEM pages are read in
    // place, so only device-backed blocks of regular files are cached here.
    ReadCacheShard* cache =
        cache_entry != nullptr ? read_cache_shard(inode) : nullptr;
    const std::uint64_t cache_epoch = cache != nullptr
        ? cache_entry->data_epoch.load(std::memory_order_acquire)
        : 0;
    const std::uint64_t inode_hash =
        cache != nullptr ? read_cache_inode_hash(inode) : 0;

    const std::uint64_t first_block = offset / kBlockSize;
    const std::uint64_t last_block = (offset + length - 1) / kBlockSize;
    boost::container::small_vector<ReadScratch, 2> scratch;
    boost::container::small_vector<BlockRead, 8> requests;
    try {
      scratch.reserve(static_cast<std::size_t>(last_block - first_block + 1));
      requests.reserve(static_cast<std::size_t>(last_block - first_block + 1));
    } catch (const std::bad_alloc&) {
      co_return errno_failure<std::size_t>(ENOMEM);
    }

    // Reserved slots are unreachable for eviction until they publish, so every
    // exit path has to return the ones this read did not fill.
    struct FillGuard {
      ReadCacheShard* cache;
      boost::container::small_vector<ReadScratch, 2>* items;
      std::size_t worker;

      ~FillGuard() {
        if (cache == nullptr || Runtime::current_worker() != worker) {
          return;
        }
        for (auto& item : *items) {
          if (item.cache_slot != kNoReadCacheSlot) {
            cache->discard(item.cache_slot);
            item.cache_slot = kNoReadCacheSlot;
          }
        }
      }
    } fill_guard{cache, &scratch,
                 cache != nullptr ? Runtime::current_worker()
                                  : detail::no_worker};

    std::size_t consumed = 0;
    std::size_t copied_since_yield = 0;
    for (std::uint64_t block_index = first_block;
         block_index <= last_block; ++block_index) {
      orchfs_core_block block{};
      if (extent_snapshot != nullptr) {
        if (!mapping_from_snapshot(*extent_snapshot, block_index, block)) {
          co_return errno_failure<std::size_t>(EIO);
        }
      } else {
        error = orchfs_core_query_block(
            inode, static_cast<std::int64_t>(block_index), &block);
        if (error != 0) {
          co_return errno_failure<std::size_t>(error);
        }
      }
      const std::uint64_t logical_start = block_index * kBlockSize;
      const std::size_t inside = static_cast<std::size_t>(
          std::max(offset, logical_start) - logical_start);
      const std::size_t chunk = static_cast<std::size_t>(std::min<std::uint64_t>(
          kBlockSize - inside, length - consumed));
      std::byte* output = destination.data() + consumed;

      if (block.type == ORCHFS_CORE_VIRTUAL_BLOCK) {
        std::size_t page_consumed = 0;
        while (page_consumed < chunk) {
          const std::size_t position = inside + page_consumed;
          const std::size_t page = position / kPageSize;
          const std::size_t in_page = position % kPageSize;
          const std::size_t part = std::min<std::size_t>(
              chunk - page_consumed, kPageSize - in_page);
          if (page >= ORCHFS_CORE_PAGE_COUNT ||
              block.nvm_page_offset[page] < 0) {
            co_return errno_failure<std::size_t>(EIO);
          }
          error = orchfs_core_read_pmem(
              block.nvm_page_offset[page] + static_cast<std::int64_t>(in_page),
              output + page_consumed, part);
          if (error != 0) {
            co_return errno_failure<std::size_t>(error);
          }
          page_consumed += part;
          copied_since_yield += part;
          if (copied_since_yield >= kYieldBytes) {
            ORCHFS_TRYV(co_await Runtime::yield());
            copied_since_yield = 0;
          }
        }
      } else if (block.type == ORCHFS_CORE_SSD_BLOCK ||
                 block.type == ORCHFS_CORE_STRATA_BLOCK) {
        std::byte* cached = cache != nullptr
            ? cache->find(inode_hash, inode, block_index, cache_epoch)
            : nullptr;
        std::uint32_t reserved = kNoReadCacheSlot;
        std::uint64_t token = 0;
        std::byte* reserved_block = cached == nullptr && cache != nullptr &&
                                    block.ssd_device_offset >= 0
            ? cache->reserve(inode_hash, inode, block_index, cache_epoch,
                             reserved, token)
            : nullptr;
        const bool cache_backed = reserved_block != nullptr;
        if (cached != nullptr) {
          std::memcpy(output, cached + inside, chunk);
          copied_since_yield += chunk;
          if (copied_since_yield >= kYieldBytes) {
            ORCHFS_TRYV(co_await Runtime::yield());
            copied_since_yield = 0;
          }
        } else if (!cache_backed && block.type == ORCHFS_CORE_SSD_BLOCK &&
                   inside == 0 && chunk == kBlockSize) {
          requests.push_back(BlockRead{
              .offset = static_cast<std::uint64_t>(block.ssd_device_offset),
              .destination = std::span<std::byte>(output, chunk),
          });
        } else {
          if (block.ssd_device_offset < 0) {
            co_return errno_failure<std::size_t>(EIO);
          }
          try {
            scratch.push_back(ReadScratch{
                .block = cache_backed ? std::vector<std::byte>()
                                      : std::vector<std::byte>(kBlockSize),
                .destination = output,
                .block_offset = inside,
                .length = chunk,
                .mapping = block,
                .strata = block.type == ORCHFS_CORE_STRATA_BLOCK,
                .cache_slot = cache_backed ? reserved : kNoReadCacheSlot,
                .cache_token = token,
            });
          } catch (const std::bad_alloc&) {
            if (cache_backed) {
              cache->discard(reserved);
            }
            co_return errno_failure<std::size_t>(ENOMEM);
          }
          auto& item = scratch.back();
          item.buffer = cache_backed ? reserved_block : item.block.data();
          requests.push_back(BlockRead{
              .offset = static_cast<std::uint64_t>(block.ssd_device_offset),
              .destination = std::span<std::byte>(item.buffer, kBlockSize),
          });
        }
      } else {
        co_return errno_failure<std::size_t>(EIO);
      }
      consumed += chunk;
    }

    if (!requests.empty()) {
      ORCHFS_TRY(bytes_read, co_await device_.read_batch(
          std::span<const BlockRead>(requests.data(), requests.size())));
      std::size_t expected = 0;
      for (const auto& request : requests) {
        expected += request.destination.size();
      }
      if (bytes_read != expected) {
        co_return errno_failure<std::size_t>(EIO);
      }
    }

    for (auto& item : scratch) {
      if (item.strata) {
        for (std::size_t page = 0; page < ORCHFS_CORE_PAGE_COUNT; ++page) {
          if (item.mapping.nvm_page_offset[page] < 0) {
            continue;
          }
          std::array<std::int16_t, kBufferMetadataEntries> metadata{};
          error = read_metadata(item.mapping.buffer_metadata_offset[page],
                                metadata);
          if (error != 0) {
            co_return errno_failure<std::size_t>(error);
          }
          error = overlay_page(
              std::span<std::byte>(item.buffer, kBlockSize)
                  .subspan(page * kPageSize, kPageSize),
              item.mapping.nvm_page_offset[page], metadata);
          if (error != 0) {
            co_return errno_failure<std::size_t>(error);
          }
        }
      }
      std::memcpy(item.destination, item.buffer + item.block_offset,
                  item.length);
      if (item.cache_slot != kNoReadCacheSlot) {
        cache->publish(item.cache_slot, item.cache_token);
        item.cache_slot = kNoReadCacheSlot;
      }
      copied_since_yield += item.length;
      if (copied_since_yield >= kYieldBytes) {
        ORCHFS_TRYV(co_await Runtime::yield());
        copied_since_yield = 0;
      }
    }
    co_return Result<std::size_t>::success(length);
  }

  Task<Result<WriteResult>> write_unlocked(
      InodeNumber inode, std::uint64_t requested_offset,
      std::span<const std::byte> source, bool append,
      bool allow_directory = false,
      LogTransaction* external_transaction = nullptr) {
    orchfs_core_inode snapshot{};
    int error = orchfs_core_snapshot(inode, &snapshot);
    if (error != 0) {
      co_return errno_failure<WriteResult>(error);
    }
    if (snapshot.type != ORCHFS_CORE_REGULAR &&
        !(allow_directory && snapshot.type == ORCHFS_CORE_DIRECTORY)) {
      co_return errno_failure<WriteResult>(EISDIR);
    }
    if (snapshot.size < 0) {
      co_return errno_failure<WriteResult>(EIO);
    }
    const std::uint64_t current_size = static_cast<std::uint64_t>(snapshot.size);
    const std::uint64_t offset = append ? current_size : requested_offset;
    if (offset > current_size) {
      co_return Result<WriteResult>::success(
          WriteResult{.bytes = 0, .offset = offset});
    }
    if (source.empty()) {
      co_return Result<WriteResult>::success(
          WriteResult{.bytes = 0, .offset = offset});
    }
    if (offset > kMaximumFileSize ||
        source.size() > kMaximumFileSize - offset) {
      co_return errno_failure<WriteResult>(EFBIG);
    }

    const std::uint64_t end = offset + source.size();
    const std::uint64_t first_block = offset / kBlockSize;
    const std::uint64_t last_block = (end - 1) / kBlockSize;
    boost::container::small_vector<orchfs_core_block, 4> blocks;
    boost::container::small_vector<BlockRead, 4> merge_reads;
    boost::container::small_vector<BlockWrite, 4> writes;
    boost::container::small_vector<BlockWrite, 4> pipelined_write_storage;
    boost::container::small_vector<PmemWrite, 8> pmem_writes;
    boost::container::small_vector<MetadataWrite, 8> metadata_writes;
    boost::container::small_vector<MergePage, 1> merges;
    try {
      const auto block_count =
          static_cast<std::size_t>(last_block - first_block + 1);
      blocks.resize(block_count);
    } catch (const std::bad_alloc&) {
      co_return errno_failure<WriteResult>(ENOMEM);
    }

    // Directory payloads are never cached, and a caller-owned transaction has
    // not committed yet when this frame returns, so neither maintains blocks.
    InodeCacheEntry* cache_entry = nullptr;
    ReadCacheShard* cache = nullptr;
    std::size_t cache_worker = detail::no_worker;
    if (read_cache_.enabled() && external_transaction == nullptr &&
        !allow_directory && snapshot.type == ORCHFS_CORE_REGULAR) {
      cache_entry = find_extent_entry(inode, true);
      cache = cache_entry != nullptr ? read_cache_shard(inode) : nullptr;
      if (cache != nullptr) {
        cache_worker = Runtime::current_worker();
      }
    }
    // Any exit other than the fully published success path may have left the
    // device or PMEM holding content the cache still mirrors, so it retires
    // every cached block of this inode rather than guessing which survived.
    struct MutationGuard {
      Impl* impl;
      InodeCacheEntry* entry;
      bool armed;

      ~MutationGuard() {
        if (armed) {
          impl->retire_cached_blocks(entry);
        }
      }
    } mutation_guard{this, cache_entry, cache_entry != nullptr};

    // The slice of source that lands in one block, given the block and the
    // bytes already placed by earlier blocks. Every loop that walks the
    // request shares it, so their chunking cannot drift apart.
    const auto block_slice = [&](std::uint64_t block_index,
                                 std::size_t position) {
      const std::uint64_t logical_start = block_index * kBlockSize;
      const auto inside = static_cast<std::size_t>(
          std::max(offset, logical_start) - logical_start);
      return BlockSlice{
          .inside = inside,
          .chunk = std::min<std::size_t>(source.size() - position,
                                         kBlockSize - inside),
      };
    };

    std::unique_ptr<LogTransaction> owned_transaction;
    LogTransaction* transaction = external_transaction;
    const bool block_aligned_overwrite =
        offset % kBlockSize == 0 && source.size() % kBlockSize == 0;
    // A write into an already allocated virtual block only changes its PMEM
    // payload, regardless of page alignment.  Keep sub-block overwrites on the
    // immutable extent snapshot as well: otherwise every 4 KiB overwrite
    // creates an empty journal transaction and republishes the whole extent
    // vector even though no mapping metadata changes.  Larger unaligned writes
    // deliberately stay on the mutable index path; copying a large file's
    // immutable extent vector after every metadata-changing overwrite is much
    // more expensive than querying the few blocks touched by the request.
    const bool cached_partial_overwrite = source.size() <= kBlockSize;
    bool stable_overwrite =
        transaction == nullptr && !allow_directory && !append &&
        end <= current_size;
    if (stable_overwrite) {
      std::shared_ptr<const ExtentSnapshot> extent_snapshot;
      if (block_aligned_overwrite || cached_partial_overwrite) {
        ORCHFS_TRY(cached, extents_for(inode, snapshot));
        extent_snapshot = std::move(cached);
      }
      std::size_t position = 0;
      for (std::size_t index = 0; index < blocks.size(); ++index) {
        const auto [inside, chunk] = block_slice(first_block + index, position);
        const bool mapped = extent_snapshot != nullptr
            ? mapping_from_snapshot(*extent_snapshot, first_block + index,
                                    blocks[index])
            : orchfs_core_query_block(
                  inode, static_cast<std::int64_t>(first_block + index),
                  &blocks[index]) == 0;
        const bool stable_mapping = mapped &&
            (blocks[index].type == ORCHFS_CORE_VIRTUAL_BLOCK ||
             (blocks[index].type == ORCHFS_CORE_SSD_BLOCK && inside == 0 &&
              chunk == kBlockSize));
        if (!stable_mapping) {
          stable_overwrite = false;
          break;
        }
        position += chunk;
      }
    }
    if (!stable_overwrite) {
      if (transaction == nullptr) {
        ORCHFS_TRY(created, LogTransaction::create());
        owned_transaction = std::move(created);
        transaction = owned_transaction.get();
      }
      repro_trace::Span prepare_trace(
          ORCHFS_TRACE_CORE_PREPARE_WRITE, 0, source.size(),
          static_cast<std::uint32_t>(blocks.size()));
      error = transaction->invoke([&] {
        return orchfs_core_prepare_write_blocks(
            inode, static_cast<std::int64_t>(first_block),
            static_cast<std::int64_t>(last_block),
            static_cast<std::int64_t>((end - 1) % kBlockSize), blocks.data());
      });
      prepare_trace.finish(source.size(), error);
      if (error != 0) {
        co_return errno_failure<WriteResult>(error);
      }
    }

    std::size_t consumed = 0;
    for (std::size_t index = 0; index < blocks.size(); ++index) {
      auto& block = blocks[index];
      const std::uint64_t block_index = first_block + index;
      const auto [inside, chunk] = block_slice(block_index, consumed);
      const std::byte* input = source.data() + consumed;

      if ((block.type == ORCHFS_CORE_SSD_BLOCK ||
           block.type == ORCHFS_CORE_STRATA_BLOCK) &&
          (inside != 0 || chunk != kBlockSize)) {
        if (transaction == nullptr) {
          co_return errno_failure<WriteResult>(EIO);
        }
        repro_trace::Span strata_trace(
            ORCHFS_TRACE_CORE_ENSURE_STRATA, 0, chunk, 1);
        error = transaction->invoke([&] {
          return orchfs_core_ensure_strata(
              inode, static_cast<std::int64_t>(block_index),
              static_cast<std::int64_t>(inside),
              static_cast<std::int64_t>(chunk), &block);
        });
        strata_trace.finish(chunk, error);
        if (error != 0) {
          co_return errno_failure<WriteResult>(error);
        }
      }

      if (block.type == ORCHFS_CORE_SSD_BLOCK) {
        if (inside != 0 || chunk != kBlockSize ||
            block.ssd_device_offset < 0) {
          co_return errno_failure<WriteResult>(EIO);
        }
        const auto ssd_offset =
            static_cast<std::uint64_t>(block.ssd_device_offset);
        writes.push_back(BlockWrite{
            .offset = ssd_offset,
            .source = std::span<const std::byte>(input, chunk),
        });
      } else if (block.type == ORCHFS_CORE_VIRTUAL_BLOCK) {
        std::size_t page_consumed = 0;
        while (page_consumed < chunk) {
          const std::size_t position = inside + page_consumed;
          const std::size_t page = position / kPageSize;
          const std::size_t in_page = position % kPageSize;
          const std::size_t part = std::min<std::size_t>(
              chunk - page_consumed, kPageSize - in_page);
          if (page >= ORCHFS_CORE_PAGE_COUNT ||
              block.nvm_page_offset[page] < 0) {
            co_return errno_failure<WriteResult>(EIO);
          }
          pmem_writes.push_back(PmemWrite{
              .offset = block.nvm_page_offset[page] +
                        static_cast<std::int64_t>(in_page),
              .source = input + page_consumed,
              .length = part,
          });
          page_consumed += part;
        }
      } else if (block.type == ORCHFS_CORE_STRATA_BLOCK) {
        if (block.ssd_device_offset < 0) {
          co_return errno_failure<WriteResult>(EIO);
        }
        if (inside == 0 && chunk == kBlockSize) {
          writes.push_back(BlockWrite{
              .offset = static_cast<std::uint64_t>(block.ssd_device_offset),
              .source = std::span<const std::byte>(input, chunk),
          });
          for (std::size_t page = 0; page < ORCHFS_CORE_PAGE_COUNT; ++page) {
            if (block.buffer_metadata_offset[page] >= 0) {
              metadata_writes.push_back(MetadataWrite{
                  .offset = block.buffer_metadata_offset[page],
              });
            }
          }
        } else {
          const std::size_t first_full_page =
              (inside + kPageSize - 1U) / kPageSize;
          const std::size_t full_page_end =
              (inside + chunk) / kPageSize;
          const std::size_t full_page_count =
              full_page_end > first_full_page
                  ? full_page_end - first_full_page
                  : 0;
          const bool write_full_pages_to_ssd =
              full_page_count >= kStrataSsdPageThreshold;
          std::size_t page_consumed = 0;
          while (page_consumed < chunk) {
            const std::size_t position = inside + page_consumed;
            const std::size_t page = position / kPageSize;
            const std::size_t in_page = position % kPageSize;
            const std::size_t part = std::min<std::size_t>(
                chunk - page_consumed, kPageSize - in_page);
            if (page >= ORCHFS_CORE_PAGE_COUNT ||
                block.nvm_page_offset[page] < 0 ||
                block.buffer_metadata_offset[page] < 0) {
              co_return errno_failure<WriteResult>(EIO);
            }

            std::array<std::int16_t, kBufferMetadataEntries> metadata{};
            error = read_metadata(block.buffer_metadata_offset[page], metadata);
            if (error != 0) {
              co_return errno_failure<WriteResult>(error);
            }
            if (write_full_pages_to_ssd && in_page == 0 &&
                part == kPageSize) {
              writes.push_back(BlockWrite{
                  .offset = static_cast<std::uint64_t>(
                      block.ssd_device_offset +
                      static_cast<std::int64_t>(page * kPageSize)),
                  .source = std::span<const std::byte>(
                      input + page_consumed, part),
              });
              metadata.fill(0);
            } else {
              if (metadata[0] == kMaximumBufferSegments) {
                try {
                  merges.push_back(MergePage{
                      .page = std::vector<std::byte>(kPageSize),
                      .ssd_offset = block.ssd_device_offset +
                                    static_cast<std::int64_t>(page * kPageSize),
                      .nvm_offset = block.nvm_page_offset[page],
                      .metadata = metadata,
                  });
                } catch (const std::bad_alloc&) {
                  co_return errno_failure<WriteResult>(ENOMEM);
                }
                auto& merge = merges.back();
                merge_reads.push_back(BlockRead{
                    .offset = static_cast<std::uint64_t>(merge.ssd_offset),
                    .destination = merge.page,
                });
                metadata.fill(0);
              }
              const auto segment = metadata[0]++;
              metadata[1 + segment * 2] =
                  static_cast<std::int16_t>(in_page);
              metadata[2 + segment * 2] =
                  static_cast<std::int16_t>(part);
              pmem_writes.push_back(PmemWrite{
                  .offset = block.nvm_page_offset[page] +
                            static_cast<std::int64_t>(in_page),
                  .source = input + page_consumed,
                  .length = part,
              });
            }
            metadata_writes.push_back(MetadataWrite{
                .offset = block.buffer_metadata_offset[page],
                .value = metadata,
            });
            page_consumed += part;
          }
        }
      } else {
        co_return errno_failure<WriteResult>(EIO);
      }
      consumed += chunk;
    }

    std::size_t initial_write_bytes = 0;
    for (const auto& request : writes) {
      initial_write_bytes += request.source.size();
    }
    std::optional<JoinHandle<Result<std::size_t>>> pipelined_writes;
    if (!merge_reads.empty() &&
        initial_write_bytes >= kPipelinedWriteThreshold) {
      pipelined_write_storage = std::move(writes);
      writes.clear();
      auto submitted = runtime_->submit(device_.write_batch(
          std::span<const BlockWrite>(pipelined_write_storage.data(),
                                      pipelined_write_storage.size())));
      if (!submitted) {
        co_return Result<WriteResult>::failure(submitted.error());
      }
      pipelined_writes.emplace(std::move(submitted).value());
    }

    if (!merge_reads.empty()) {
      auto read_result = co_await device_.read_batch(
          std::span<const BlockRead>(merge_reads.data(), merge_reads.size()));
      if (pipelined_writes) {
        auto joined = co_await std::move(*pipelined_writes);
        if (!read_result) {
          co_return Result<WriteResult>::failure(read_result.error());
        }
        if (!joined) {
          co_return Result<WriteResult>::failure(joined.error());
        }
        auto write_result = std::move(joined).value();
        if (!write_result) {
          co_return Result<WriteResult>::failure(write_result.error());
        }
        if (write_result.value() != initial_write_bytes) {
          co_return errno_failure<WriteResult>(EIO);
        }
      } else if (!read_result) {
        co_return Result<WriteResult>::failure(read_result.error());
      }
      const auto bytes_read = read_result.value();
      std::size_t expected = 0;
      for (const auto& request : merge_reads) {
        expected += request.destination.size();
      }
      if (bytes_read != expected) {
        co_return errno_failure<WriteResult>(EIO);
      }
      for (auto& merge : merges) {
        error = overlay_page(merge.page, merge.nvm_offset, merge.metadata);
        if (error != 0) {
          co_return errno_failure<WriteResult>(error);
        }
        writes.push_back(BlockWrite{
            .offset = static_cast<std::uint64_t>(merge.ssd_offset),
            .source = merge.page,
        });
      }
    }

    if (!writes.empty()) {
      ORCHFS_TRY(bytes_written, co_await device_.write_batch(
          std::span<const BlockWrite>(writes.data(), writes.size())));
      std::size_t expected = 0;
      for (const auto& request : writes) {
        expected += request.source.size();
      }
      if (bytes_written != expected) {
        co_return errno_failure<WriteResult>(EIO);
      }
      if ((strict_durability() || external_transaction != nullptr) &&
          device_.write_durability() == DeviceWriteDurability::flush) {
        ORCHFS_TRYV(co_await device_.flush());
      }
    }

    std::size_t copied_since_yield = 0;
    for (const auto& operation : pmem_writes) {
      error = allow_directory
          ? transaction->add_pmem(operation.offset, operation.source,
                                  operation.length)
          : orchfs_core_write_pmem(operation.offset, operation.source,
                                   operation.length);
      if (error != 0) {
        co_return errno_failure<WriteResult>(error);
      }
      copied_since_yield += operation.length;
      if (copied_since_yield >= kYieldBytes) {
        ORCHFS_TRYV(co_await Runtime::yield());
        copied_since_yield = 0;
      }
    }
    for (const auto& operation : metadata_writes) {
      error = transaction->add_pmem(operation.offset, operation.value.data(),
                                    kBufferMetadataSize);
      if (error != 0) {
        co_return errno_failure<WriteResult>(error);
      }
    }

    // nvm_write() uses non-temporal stores. This must execute on the inode
    // owner that issued them; a later journal fence on worker 0 cannot order
    // stores from another core. Strict mode has also completed any required
    // device flush here. POSIX mode deliberately permits the journaled mapping
    // to become durable before a later device flush, giving it data=writeback
    // crash semantics until an explicit durability fence.
    error = orchfs_core_persist_pmem();
    if (error != 0) {
      co_return errno_failure<WriteResult>(error);
    }

    if (end > current_size) {
      error = transaction->invoke(
          [&] { return orchfs_core_set_size(inode, end); });
      if (error != 0) {
        co_return errno_failure<WriteResult>(error);
      }
    }
    if (owned_transaction) {
      // RECORD_PMEM updates become visible only when commit applies their redo
      // records. The transaction abort path also restores live metadata and
      // releases allocations. Awaiting the commit is therefore a visibility
      // and ownership requirement in both modes; POSIX mode defers only the
      // device flush.
      ORCHFS_TRYV(co_await journal_.commit(owned_transaction->release()));
      error = orchfs_core_snapshot(inode, &snapshot);
      if (error == 0) {
        publish(snapshot);
        if (!allow_directory && snapshot.type == ORCHFS_CORE_REGULAR &&
            snapshot.size >= 0) {
          if (block_aligned_overwrite || cached_partial_overwrite) {
            repro_trace::Span publish_trace(
                ORCHFS_TRACE_CORE_PUBLISH_EXTENT, 0, source.size(),
                static_cast<std::uint32_t>(blocks.size()));
            publish_extent_update(
                inode, current_size, static_cast<std::uint64_t>(snapshot.size),
                first_block,
                std::span<const orchfs_core_block>(blocks.data(),
                                                   blocks.size()));
            publish_trace.finish(source.size(), 0);
          } else {
            erase_extents(inode);
          }
        }
      } else {
        erase_extents(inode);
      }
    }
    // A frame that no longer runs on the owner lane may not touch the shard,
    // so the mutation guard is left armed and the blocks are retired instead.
    if (cache != nullptr && Runtime::current_worker() == cache_worker) {
      // The epoch is read here because an uncertain mapping above may already
      // have retired this inode; a block stored under the newer value then
      // replaces nothing the retirement was meant to remove.
      const std::uint64_t epoch =
          cache_entry->data_epoch.load(std::memory_order_acquire);
      const std::uint64_t inode_hash = read_cache_inode_hash(inode);
      std::size_t position = 0;
      for (std::size_t index = 0; index < blocks.size(); ++index) {
        const std::uint64_t block_index = first_block + index;
        const auto [inside, chunk] = block_slice(block_index, position);
        // Only a plain SSD block carries exactly the bytes this write issued.
        // A STRATA block keeps its content split across PMEM overlay pages, so
        // its cached copy is dropped instead of reconstructed here.
        const bool refreshable = blocks[index].type == ORCHFS_CORE_SSD_BLOCK &&
                                 inside == 0 && chunk == kBlockSize;
        cache->refresh(inode_hash, inode, block_index, epoch,
                       refreshable ? source.subspan(position, chunk)
                                   : std::span<const std::byte>{});
        position += chunk;
      }
      mutation_guard.armed = false;
    }
    co_return Result<WriteResult>::success(
        WriteResult{.bytes = source.size(), .offset = offset});
  }

  Runtime* runtime_;
  AsyncBlockDevice device_;
  JournalService journal_;
  detail::NamespaceCoordinator namespace_;
  std::vector<WorkerDirectoryCache> directory_cache_;
  std::array<InodeCacheEntry, kExtentCacheEntries> extent_cache_{};
  ReadCache read_cache_;
  DurabilityMode durability_;
};

KfsCoroutineCore::KfsCoroutineCore(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}

KfsCoroutineCore::~KfsCoroutineCore() = default;

Result<std::shared_ptr<KfsCoroutineCore>> KfsCoroutineCore::create(
    Runtime& runtime, DurabilityMode durability,
    std::size_t read_cache_bytes) {
  try {
    ReadCache read_cache;
    if (read_cache_bytes != 0 &&
        !read_cache.configure(read_cache_bytes, runtime.worker_count())) {
      // A requested cache that cannot be mapped is a configuration failure,
      // not a reason to run with a silently different data path.
      return Result<std::shared_ptr<KfsCoroutineCore>>::failure(
          std::make_error_code(std::errc::invalid_argument));
    }
    auto core = std::shared_ptr<KfsCoroutineCore>(
        new KfsCoroutineCore(std::make_unique<Impl>(
            runtime, durability, std::move(read_cache))));
    return Result<std::shared_ptr<KfsCoroutineCore>>::success(std::move(core));
  } catch (const std::bad_alloc&) {
    return Result<std::shared_ptr<KfsCoroutineCore>>::failure(
        std::make_error_code(std::errc::not_enough_memory));
  }
}

Task<Result<OpenedNode>> KfsCoroutineCore::open(
    std::string path, int flags, std::uint32_t mode) {
  co_return co_await impl_->open_path(path, flags, mode);
}

Task<Result<OpenedNode>> KfsCoroutineCore::open_at(
    InodeNumber directory, std::string path, int flags, std::uint32_t mode) {
  co_return co_await impl_->open_path(path, flags, mode, directory);
}

Task<Result<void>> KfsCoroutineCore::close(OpenedNode node) {
  if (node.inode < 0 || node.type == NodeType::unknown) {
    co_return errno_failure<void>(EBADF);
  }
  co_return co_await impl_->release(node);
}

Task<Result<std::size_t>> KfsCoroutineCore::read(
    InodeNumber inode, std::uint64_t offset,
    std::span<std::byte> destination) {
  repro_trace::Span trace(ORCHFS_TRACE_CORE_READ, 0, destination.size());
  if (offset > static_cast<std::uint64_t>(
                   std::numeric_limits<std::int64_t>::max()) ||
      destination.size() >
          static_cast<std::uint64_t>(
              std::numeric_limits<std::int64_t>::max()) - offset) {
    co_return errno_failure<std::size_t>(EOVERFLOW);
  }
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  ORCHFS_TRY(range, impl_->range_for(inode));
  ORCHFS_WITH_RANGE_LOCK(
      result, *range, offset, range_length(offset, destination.size()),
      RangeMode::read, impl_->read_unlocked(inode, offset, destination));
  trace.finish(result ? result.value() : 0,
               result ? std::error_code{} : result.error());
  co_return result;
}

Task<Result<WriteResult>> KfsCoroutineCore::write(
    InodeNumber inode, std::uint64_t offset,
    std::span<const std::byte> source, bool append) {
  repro_trace::Span trace(ORCHFS_TRACE_CORE_WRITE, 0, source.size());
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  ORCHFS_TRY(range, impl_->range_for(inode));
  const std::uint64_t range_start = append ? 0 : offset;
  const std::uint64_t length = append ? kWholeFile
                                      : range_length(offset, source.size());
  ORCHFS_WITH_RANGE_LOCK(
      result, *range, range_start, length, RangeMode::write,
      impl_->write_unlocked(inode, offset, source, append));
  trace.finish(result ? result.value().bytes : 0,
               result ? std::error_code{} : result.error());
  co_return result;
}

bool KfsCoroutineCore::write_is_durable_on_completion() const noexcept {
  return impl_->write_durable_on_completion();
}

Result<void> KfsCoroutineCore::attach_device_memory() noexcept {
  return impl_->attach_device_memory();
}

Result<void> KfsCoroutineCore::detach_device_memory() noexcept {
  return impl_->detach_device_memory();
}

std::size_t KfsCoroutineCore::read_cache_bytes() const noexcept {
  return impl_->read_cache_bytes();
}

Task<Result<FileStat>> KfsCoroutineCore::stat(std::string path) {
  auto located = co_await impl_->resolve(path);
  if (located) {
    impl_->publish(located.value().inode);
  }
  if (!located) {
    co_return Result<FileStat>::failure(located.error());
  }
  co_return Result<FileStat>::success(file_stat(located.value().inode));
}

Task<Result<FileStat>> KfsCoroutineCore::stat(InodeNumber inode) {
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  auto cached = impl_->cached(inode);
  if (cached) {
    co_return cached;
  }
  orchfs_core_inode snapshot{};
  const int error = orchfs_core_snapshot(inode, &snapshot);
  if (error != 0) {
    co_return errno_failure<FileStat>(error);
  }
  impl_->publish(snapshot);
  co_return Result<FileStat>::success(file_stat(snapshot));
}

Task<Result<FileSystemStat>> KfsCoroutineCore::statfs(InodeNumber inode) {
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  orchfs_core_inode snapshot{};
  const int error = orchfs_core_snapshot(inode, &snapshot);
  if (error != 0) {
    co_return errno_failure<FileSystemStat>(error);
  }
  co_return Result<FileSystemStat>::success(FileSystemStat{
      .type = EXT2_SUPER_MAGIC,
      .block_size = kBlockSize,
      .blocks = (std::uint64_t{1} << 40U) / kBlockSize,
      .blocks_free = (std::uint64_t{1} << 39U) / kBlockSize,
      .blocks_available = (std::uint64_t{1} << 39U) / kBlockSize,
      .files = std::uint64_t{1} << 21U,
      .files_free = std::uint64_t{1} << 20U,
      .name_length = ORCHFS_CORE_DIRENT_NAME_MAX,
      .fragment_size = kPageSize,
      .flags = 0,
  });
}

Task<Result<std::uint64_t>> KfsCoroutineCore::seek(
    InodeNumber inode, std::uint64_t current_offset,
    std::int64_t offset, int whence) {
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  std::uint64_t base = 0;
  if (whence == SEEK_CUR) {
    base = current_offset;
  } else if (whence == SEEK_END) {
    orchfs_core_inode snapshot{};
    const int error = orchfs_core_snapshot(inode, &snapshot);
    if (error != 0) {
      co_return errno_failure<std::uint64_t>(error);
    }
    if (snapshot.size < 0) {
      co_return errno_failure<std::uint64_t>(EIO);
    }
    base = static_cast<std::uint64_t>(snapshot.size);
  } else if (whence != SEEK_SET) {
    co_return errno_failure<std::uint64_t>(EINVAL);
  }
  std::uint64_t value = 0;
  if (offset < 0) {
    const auto magnitude = static_cast<std::uint64_t>(-(offset + 1)) + 1;
    if (magnitude > base) {
      co_return errno_failure<std::uint64_t>(EINVAL);
    }
    value = base - magnitude;
  } else {
    if (static_cast<std::uint64_t>(offset) >
        static_cast<std::uint64_t>(
            std::numeric_limits<std::int64_t>::max()) - base) {
      co_return errno_failure<std::uint64_t>(EOVERFLOW);
    }
    value = base + static_cast<std::uint64_t>(offset);
  }
  co_return Result<std::uint64_t>::success(value);
}

Task<Result<void>> KfsCoroutineCore::truncate(std::string path,
                                               std::uint64_t size) {
  if (size > kMaximumFileSize) {
    co_return errno_failure<void>(EFBIG);
  }
  auto opened = co_await open(std::move(path), O_WRONLY, 0);
  if (!opened) {
    co_return Result<void>::failure(opened.error());
  }
  const auto node = opened.value();
  auto result = co_await truncate(node.inode, size);
  auto closed = co_await close(node);
  if (!closed && result) {
    result = Result<void>::failure(closed.error());
  }
  co_return result;
}

Task<Result<void>> KfsCoroutineCore::truncate(InodeNumber inode,
                                               std::uint64_t size) {
  if (size > kMaximumFileSize) {
    co_return errno_failure<void>(EFBIG);
  }
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  ORCHFS_TRY(range, impl_->range_for(inode));
  ORCHFS_TRY(permit, co_await range->acquire(
      0, kWholeFile, RangeMode::write));
  orchfs_core_inode snapshot{};
  int error = orchfs_core_snapshot(inode, &snapshot);
  Result<void> result = error == 0 ? Result<void>::success()
                                   : errno_failure<void>(error);
  if (result && snapshot.size < 0) {
    result = errno_failure<void>(EIO);
  }
  if (result && snapshot.type != ORCHFS_CORE_REGULAR) {
    result = errno_failure<void>(EISDIR);
  }
  const std::uint64_t old_extent_size = snapshot.size > 0
      ? static_cast<std::uint64_t>(snapshot.size)
      : 0;
  if (result && size > static_cast<std::uint64_t>(snapshot.size)) {
    static const std::array<std::byte, kYieldBytes> zeros{};
    std::uint64_t cursor = static_cast<std::uint64_t>(snapshot.size);
    while (result && cursor < size) {
      const auto chunk = static_cast<std::size_t>(
          std::min<std::uint64_t>(zeros.size(), size - cursor));
      auto written = co_await impl_->write_unlocked(
          inode, cursor, std::span<const std::byte>(zeros.data(), chunk), false);
      if (!written) {
        result = Result<void>::failure(written.error());
      } else if (written.value().bytes != chunk) {
        result = errno_failure<void>(EIO);
      } else {
        cursor += chunk;
      }
    }
  } else if (result) {
    auto transaction_result = LogTransaction::create();
    if (!transaction_result) {
      result = Result<void>::failure(transaction_result.error());
    } else {
      auto transaction = std::move(transaction_result).value();
      error = transaction->invoke(
          [&] { return orchfs_core_set_size(inode, size); });
      if (error != 0) {
        result = errno_failure<void>(error);
      } else {
        result = co_await impl_->journal_.commit(transaction->release());
      }
      if (result && orchfs_core_snapshot(inode, &snapshot) == 0) {
        impl_->publish(snapshot);
        impl_->publish_extent_update(
            inode, old_extent_size,
            static_cast<std::uint64_t>(snapshot.size), 0, {});
      } else if (result) {
        impl_->erase_extents(inode);
      }
    }
  }
  // Both directions may free, reallocate, or zero blocks the cache mirrors,
  // and a failed grow can stop after part of its zero fill reached the device.
  impl_->invalidate_read_cache(inode);
  auto released = co_await permit.release();
  if (!released && result) {
    co_return Result<void>::failure(released.error());
  }
  co_return result;
}

Task<Result<void>> KfsCoroutineCore::sync(InodeNumber inode) {
  repro_trace::Span trace(ORCHFS_TRACE_CORE_SYNC);
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  ORCHFS_TRY(range, impl_->range_for(inode));
  ORCHFS_TRY(permit, co_await range->acquire(
      0, kWholeFile, RangeMode::write));
  Result<void> result = co_await impl_->durability_fence();
  auto released = co_await permit.release();
  detail::fold_range_lock_release(result, released);
  trace.finish(0, result ? std::error_code{} : result.error());
  co_return result;
}

Task<Result<void>> KfsCoroutineCore::make_directory(
    std::string path, std::uint32_t mode) {
  auto parent = co_await impl_->resolve_parent(path);
  Result<void> result = parent
      ? Result<void>::success()
      : Result<void>::failure(parent.error());
  std::optional<detail::NamespaceCoordinator::LockSet> guard;
  if (result) {
    auto acquired = co_await impl_->namespace_.acquire_parent(
        parent.value().parent, RangeMode::write);
    if (!acquired) {
      result = Result<void>::failure(acquired.error());
    } else {
      guard.emplace(std::move(acquired).value());
      auto created = co_await impl_->create_node_locked(
          parent.value().parent, std::move(parent.value().name),
          ORCHFS_CORE_DIRECTORY, mode);
      result = created ? Result<void>::success()
                       : Result<void>::failure(created.error());
    }
  }
  if (guard) {
    auto released = co_await guard->release();
    detail::fold_range_lock_release(result, released);
  }
  co_return result;
}

Task<Result<void>> KfsCoroutineCore::remove_directory(std::string path) {
  co_return co_await impl_->remove_path(path, ORCHFS_CORE_DIRECTORY);
}

Task<Result<void>> KfsCoroutineCore::unlink(std::string path) {
  co_return co_await impl_->remove_path(path, ORCHFS_CORE_REGULAR);
}

Task<Result<void>> KfsCoroutineCore::rename(std::string old_path,
                                             std::string new_path) {
  co_return co_await impl_->rename_path(old_path, new_path);
}

Task<Result<OpenedNode>> KfsCoroutineCore::open_directory(std::string path) {
  ORCHFS_TRY(opened,
             co_await open(std::move(path), O_RDONLY | O_DIRECTORY, 0));
  if (opened.type != NodeType::directory) {
    co_return errno_failure<OpenedNode>(ENOTDIR);
  }
  co_return Result<OpenedNode>::success(std::move(opened));
}

Task<Result<OpenedNode>> KfsCoroutineCore::open_directory(InodeNumber inode) {
  auto state_acquired = co_await impl_->namespace_.acquire_inode_state(inode);
  if (!state_acquired) {
    co_return Result<OpenedNode>::failure(state_acquired.error());
  }
  auto state = std::move(state_acquired).value();
  orchfs_core_inode snapshot{};
  const int error = orchfs_core_snapshot(inode, &snapshot);
  Result<OpenedNode> result = error == 0
      ? Result<OpenedNode>::success(opened_node(snapshot))
      : errno_failure<OpenedNode>(error);
  if (result && snapshot.type != ORCHFS_CORE_DIRECTORY) {
    result = errno_failure<OpenedNode>(ENOTDIR);
  }
  if (result) {
    impl_->publish(snapshot);
    auto retained = impl_->namespace_.retain_locked(inode);
    if (!retained) {
      result = Result<OpenedNode>::failure(retained.error());
    }
  }
  auto released = co_await state.release();
  if (!released && result) {
    auto dropped = co_await impl_->release(result.value());
    (void)dropped;
    co_return Result<OpenedNode>::failure(released.error());
  }
  co_return result;
}

Task<Result<std::optional<DirectoryReadResult>>>
KfsCoroutineCore::try_read_directory_cached(
    InodeNumber inode, std::uint64_t cursor,
    std::span<DirectoryRecord> entries) {
  using OptionalRead = std::optional<DirectoryReadResult>;
  if (cursor % ORCHFS_CORE_DIRENT_SIZE != 0) {
    co_return errno_failure<OptionalRead>(EINVAL);
  }
  const std::size_t requester_worker = Runtime::current_worker();
  ORCHFS_TRYV(co_await impl_->runtime_->schedule_on(requester_worker));
  if (requester_worker >= impl_->runtime_->worker_count()) {
    co_return Result<OptionalRead>::failure(Errc::invalid_worker);
  }

  auto& local = impl_->directory_cache_entry(requester_worker, inode);
  const std::uint64_t generation =
      impl_->namespace_.directory_generation(inode);
  if (local.inode != inode || local.generation != generation ||
      local.snapshot == nullptr) {
    auto cached = impl_->namespace_.versioned_directory_snapshot(inode);
    if (!cached) {
      if (local.inode == inode) {
        local = {};
      }
      co_return cached.error().value() == ENOENT
          ? Result<OptionalRead>::success(std::nullopt)
          : Result<OptionalRead>::failure(cached.error());
    }
    local.inode = inode;
    local.generation = cached.value().generation;
    local.snapshot = std::move(cached).value().snapshot;
  }
  auto enumerated = Impl::enumerate_directory_snapshot(
      cursor, entries, local.snapshot->byte_size, *local.snapshot);
  co_return enumerated
      ? Result<OptionalRead>::success(enumerated.value())
      : Result<OptionalRead>::failure(enumerated.error());
}

Task<Result<DirectoryReadResult>> KfsCoroutineCore::read_directory(
    InodeNumber inode, std::uint64_t cursor,
    std::span<DirectoryRecord> entries) {
  if (cursor % ORCHFS_CORE_DIRENT_SIZE != 0) {
    co_return errno_failure<DirectoryReadResult>(EINVAL);
  }
  ORCHFS_TRYV(co_await impl_->schedule_inode_owner(inode));
  ORCHFS_TRY(range, impl_->range_for(inode));
  ORCHFS_TRY(permit, co_await range->acquire(
      0, kWholeFile, RangeMode::read));
  orchfs_core_inode snapshot{};
  int error = orchfs_core_snapshot(inode, &snapshot);
  Result<DirectoryReadResult> result =
      error == 0 ? Result<DirectoryReadResult>::success(
                       DirectoryReadResult{.count = 0, .next_cursor = cursor})
                 : errno_failure<DirectoryReadResult>(error);
  if (result && snapshot.type != ORCHFS_CORE_DIRECTORY) {
    result = errno_failure<DirectoryReadResult>(ENOTDIR);
  }
  if (result && (snapshot.size < 0 ||
                 snapshot.size % ORCHFS_CORE_DIRENT_SIZE != 0)) {
    result = errno_failure<DirectoryReadResult>(EIO);
  }

  if (result && !entries.empty() &&
      cursor < static_cast<std::uint64_t>(snapshot.size)) {
    const auto byte_size = static_cast<std::uint64_t>(snapshot.size);
    auto cached = impl_->namespace_.directory_snapshot(inode, byte_size);
    if (!cached && cached.error().value() == ENOENT) {
      cached = co_await impl_->build_directory_snapshot(inode, byte_size);
    }
    if (!cached) {
      result = Result<DirectoryReadResult>::failure(cached.error());
    } else {
      result = Impl::enumerate_directory_snapshot(
          cursor, entries, byte_size, *cached.value());
    }
  }
  auto released = co_await permit.release();
  if (!released && result) {
    co_return Result<DirectoryReadResult>::failure(released.error());
  }
  co_return result;
}

Task<Result<bool>> KfsCoroutineCore::migrate(std::size_t max_operations) {
  for (std::size_t migrated = 0; migrated < max_operations; ++migrated) {
    ORCHFS_TRYV(co_await impl_->schedule_migration_owner());

    orchfs_migration_plan* plan = nullptr;
    int error = orchfs_prepare_migration(&plan);
    if (error == EAGAIN) {
      co_return Result<bool>::success(false);
    }
    if (error != 0) {
      co_return errno_failure<bool>(error);
    }

    const InodeNumber inode = orchfs_migration_inode(plan);
    const std::uint64_t migration_file_offset =
        orchfs_migration_file_offset(plan);
    const std::uint64_t migration_length = orchfs_migration_length(plan);
    auto inode_scheduled = co_await impl_->schedule_inode_owner(inode);
    if (!inode_scheduled) {
      orchfs_finish_migration(plan, ECANCELED);
      co_return Result<bool>::failure(inode_scheduled.error());
    }
    auto range = impl_->range_for(inode);
    if (!range) {
      orchfs_finish_migration(plan, ECANCELED);
      co_return Result<bool>::failure(range.error());
    }
    auto range_acquired = co_await range.value()->acquire(
        migration_file_offset, migration_length, RangeMode::write);
    if (!range_acquired) {
      orchfs_finish_migration(plan, ECANCELED);
      co_return Result<bool>::failure(range_acquired.error());
    }
    auto range_permit = std::move(range_acquired).value();

    error = orchfs_prepare_migration_io(plan);
    if (error == 0) {
      const auto data = std::span(
          static_cast<const std::byte*>(orchfs_migration_data(plan)),
          static_cast<std::size_t>(orchfs_migration_length(plan)));
      auto written = co_await impl_->device_.write(
          orchfs_migration_device_offset(plan), data);
      if (!written) {
        error = written.error().value() > 0 ? written.error().value() : EIO;
      } else if (written.value() != data.size()) {
        error = EIO;
      }
    }
    if (error == 0 &&
        impl_->device_.write_durability() == DeviceWriteDurability::flush) {
      auto flushed = co_await impl_->device_.flush();
      if (!flushed) {
        error = flushed.error().value() > 0
            ? flushed.error().value() : EIO;
      }
    }
    if (error == 0) {
      auto transaction_result = LogTransaction::create();
      if (!transaction_result) {
        error = transaction_result.error().value();
        orchfs_finish_migration(plan, error);
        plan = nullptr;
      } else {
        auto transaction = std::move(transaction_result).value();
        error = orchfs_log_transaction_record_allocation(
            transaction->get(), kSsdBlockExtent,
            orchfs_migration_new_ssd_block(plan));
        if (error == 0) {
          error = transaction->invoke(
              [&] { return orchfs_finish_migration(plan, 0); });
          plan = nullptr;
          if (error == 0) {
            auto committed =
                co_await impl_->journal_.commit(transaction->release());
            if (!committed) {
              error = committed.error().value() > 0
                  ? committed.error().value() : EIO;
            }
          }
        } else {
          orchfs_finish_migration(plan, error);
          plan = nullptr;
        }
      }
    } else {
      orchfs_finish_migration(plan, error);
      plan = nullptr;
    }

    if (error == 0) {
      impl_->refresh_extent_range(inode, migration_file_offset,
                                  migration_length);
      // The migrated range now resolves to a different device block, so any
      // cached copy of it describes the pre-migration mapping.
      impl_->invalidate_read_cache(inode);
    }

    auto range_released = co_await range_permit.release();
    if (!range_released) {
      co_return Result<bool>::failure(range_released.error());
    }
    if (error != 0 && error != ESTALE) {
      co_return errno_failure<bool>(error);
    }
  }
  ORCHFS_TRYV(co_await impl_->schedule_migration_owner());
  co_return Result<bool>::success(orchfs_migration_has_pending() != 0);
}

Task<Result<void>> KfsCoroutineCore::close_directory(OpenedNode node) {
  if (node.type != NodeType::directory) {
    co_return errno_failure<void>(EBADF);
  }
  co_return co_await impl_->release(node);
}

Task<Result<void>> KfsCoroutineCore::shutdown() {
  co_return co_await impl_->durability_fence();
}

}  // namespace orchfs::async
