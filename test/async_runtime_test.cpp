#include "orchfs/async/detail/concurrency.hpp"
#include "orchfs/async/detail/range_lock.hpp"
#include "orchfs/async/detail/cpu_list.hpp"
#include "orchfs/async/range_arbiter.hpp"
#include "orchfs/async/runtime.hpp"

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <coroutine>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

#include <pthread.h>
#include <sched.h>
#include <sys/eventfd.h>
#include <sys/wait.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

using namespace std::chrono_literals;
using orchfs::async::Errc;
using orchfs::async::JoinHandle;
using orchfs::async::RangeArbiter;
using orchfs::async::RangeMode;
using orchfs::async::Result;
using orchfs::async::Runtime;
using orchfs::async::RuntimeOptions;
using orchfs::async::Task;

namespace {

[[noreturn]] void fail(std::string_view message) {
    std::cerr << "async runtime test failed: " << message << '\n';
    std::abort();
}

void check(bool condition, std::string_view message) {
    if (!condition) {
        fail(message);
    }
}

struct InboxTestNode {
    std::size_t producer{};
    std::size_t sequence{};
    InboxTestNode* next{};
};

void test_mpsc_inbox() {
    constexpr std::size_t kProducers = 4;
    constexpr std::size_t kNodesPerProducer = 128;

    orchfs::async::detail::MpscInbox<InboxTestNode> inbox;
    InboxTestNode first{.sequence = 0};
    InboxTestNode second{.sequence = 1};
    InboxTestNode third{.sequence = 2};
    inbox.push(first);
    inbox.push(second);
    inbox.push(third);
    InboxTestNode* ordered = inbox.drain();
    check(ordered == &first && ordered->next == &second &&
              ordered->next->next == &third && third.next == nullptr,
          "MPSC inbox FIFO drain");
    check(inbox.empty(), "MPSC inbox empty after drain");

    std::array<std::array<InboxTestNode, kNodesPerProducer>, kProducers>
        nodes{};
    std::atomic<bool> start{false};
    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (std::size_t producer = 0; producer < kProducers; ++producer) {
        producers.emplace_back([&, producer] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (std::size_t sequence = 0; sequence < kNodesPerProducer;
                 ++sequence) {
                auto& node = nodes[producer][sequence];
                node.producer = producer;
                node.sequence = sequence;
                inbox.push(node);
            }
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& producer : producers) {
        producer.join();
    }

    std::array<std::size_t, kProducers> next_sequence{};
    std::size_t count = 0;
    for (InboxTestNode* node = inbox.drain(); node != nullptr;
         node = node->next) {
        check(node->producer < kProducers, "MPSC inbox producer index");
        check(node->sequence == next_sequence[node->producer],
              "MPSC inbox per-producer FIFO order");
        ++next_sequence[node->producer];
        ++count;
    }
    check(count == kProducers * kNodesPerProducer,
          "MPSC inbox concurrent node count");
    for (const std::size_t sequence : next_sequence) {
        check(sequence == kNodesPerProducer,
              "MPSC inbox concurrent producer count");
    }
    check(inbox.empty(), "MPSC inbox empty after concurrent drain");
}

[[nodiscard]] std::chrono::nanoseconds thread_cpu_time(pthread_t thread) {
    clockid_t clock{};
    check(::pthread_getcpuclockid(thread, &clock) == 0,
          "worker CPU clock lookup");

    timespec value{};
    check(::clock_gettime(clock, &value) == 0, "worker CPU clock sample");
    return std::chrono::seconds(value.tv_sec) +
           std::chrono::nanoseconds(value.tv_nsec);
}

template <typename Predicate>
void wait_until(Predicate&& predicate, std::string_view message) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            fail(message);
        }
        std::this_thread::sleep_for(1ms);
    }
}

Task<int> answer_task() {
    co_return 42;
}

Task<Result<int>> try_value_task(Result<int> input) {
    ORCHFS_TRY(value, std::move(input));
    co_return Result<int>::success(value + 1);
}

Task<Result<std::string>> try_cross_type_task(Result<int> input) {
    ORCHFS_TRY(value, std::move(input));
    co_return Result<std::string>::success(std::to_string(value));
}

Task<Result<int>> try_void_task(Result<void> input) {
    ORCHFS_TRYV(input);
    co_return Result<int>::success(7);
}

Task<Result<std::size_t>> owner_task(Runtime& runtime, std::size_t owner) {
    auto scheduled = co_await runtime.schedule_on(owner);
    if (!scheduled) {
        co_return Result<std::size_t>::failure(scheduled.error());
    }
    if (Runtime::current() != &runtime || Runtime::current_worker() != owner) {
        co_return Result<std::size_t>::failure(Errc::wrong_runtime);
    }
    auto yielded = co_await Runtime::yield();
    if (!yielded) {
        co_return Result<std::size_t>::failure(yielded.error());
    }
    co_return Result<std::size_t>::success(Runtime::current_worker());
}

Task<Result<void>> compatible_reader(RangeArbiter& arbiter,
                                     std::atomic<unsigned>& entered,
                                     std::atomic<bool>& release) {
    auto acquired = co_await arbiter.acquire(17, 4096, RangeMode::read);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    entered.fetch_add(1, std::memory_order_release);
    while (!release.load(std::memory_order_acquire)) {
        auto yielded = co_await Runtime::yield();
        if (!yielded) {
            co_return Result<void>::failure(yielded.error());
        }
    }
    auto released = co_await permit.release();
    co_return released;
}

Task<Result<void>> leading_reader(RangeArbiter& arbiter,
                                  std::atomic<bool>& entered,
                                  std::atomic<bool>& release) {
    auto acquired = co_await arbiter.acquire(0, 1, RangeMode::read);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    entered.store(true, std::memory_order_release);
    while (!release.load(std::memory_order_acquire)) {
        (void)co_await Runtime::yield();
    }
    co_return co_await permit.release();
}

Task<Result<void>> phased_writer(RangeArbiter& arbiter,
                                 std::atomic<unsigned>& order,
                                 std::atomic<bool>& entered,
                                 std::atomic<bool>& release) {
    auto acquired = co_await arbiter.acquire(1024, 1024, RangeMode::write);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    unsigned expected = 0;
    check(order.compare_exchange_strong(expected, 1),
          "writer did not enter first phase");
    entered.store(true, std::memory_order_release);
    while (!release.load(std::memory_order_acquire)) {
        (void)co_await Runtime::yield();
    }
    co_return co_await permit.release();
}

Task<Result<void>> late_reader(RangeArbiter& arbiter,
                               std::atomic<unsigned>& order,
                               std::atomic<bool>& entered) {
    auto acquired = co_await arbiter.acquire(2048, 1, RangeMode::read);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    unsigned expected = 1;
    check(order.compare_exchange_strong(expected, 2),
          "late reader bypassed queued writer");
    entered.store(true, std::memory_order_release);
    co_return co_await permit.release();
}

Task<Result<void>> pinning_task(Runtime& runtime, RangeArbiter& arbiter) {
    auto acquired = co_await arbiter.acquire(0, 1, RangeMode::write);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    check(permit.first_block() == 0 && permit.block_count() == 1,
          "32 KiB normalization failed");

    const std::size_t pinned_worker = Runtime::current_worker();
    for (unsigned i = 0; i < 32; ++i) {
        auto yielded = co_await Runtime::yield();
        if (!yielded || Runtime::current_worker() != pinned_worker) {
            co_return Result<void>::failure(Errc::pinned_to_worker);
        }
    }

    const std::size_t other = (pinned_worker + 1) % runtime.worker_count();
    auto migrate = co_await runtime.schedule_on(other);
    if (other != pinned_worker &&
        migrate.error() != orchfs::async::make_error_code(Errc::pinned_to_worker)) {
        co_return Result<void>::failure(Errc::pinned_to_worker);
    }
    co_return co_await permit.release();
}

Task<Result<int>> unobserved_failure_task() {
    co_return Result<int>::failure(std::make_error_code(std::errc::io_error));
}

Task<void> detached_task(std::atomic<bool>& completed) {
    for (unsigned i = 0; i < 8; ++i) {
        (void)co_await Runtime::yield();
    }
    completed.store(true, std::memory_order_release);
}

struct ExternalResume {
    std::mutex mutex;
    std::coroutine_handle<> coroutine{};
    pthread_t suspended_thread{};

    struct Awaiter {
        ExternalResume& state;

        [[nodiscard]] bool await_ready() const noexcept {
            return false;
        }

        void await_suspend(std::coroutine_handle<> handle) noexcept {
            std::lock_guard lock(state.mutex);
            state.suspended_thread = ::pthread_self();
            state.coroutine = handle;
        }

        void await_resume() const noexcept {}
    };

    [[nodiscard]] Awaiter wait() noexcept {
        return {*this};
    }

    [[nodiscard]] std::coroutine_handle<> take() noexcept {
        std::lock_guard lock(mutex);
        return std::exchange(coroutine, {});
    }

    [[nodiscard]] bool ready() noexcept {
        std::lock_guard lock(mutex);
        return static_cast<bool>(coroutine);
    }

    [[nodiscard]] pthread_t worker_thread() noexcept {
        std::lock_guard lock(mutex);
        return suspended_thread;
    }
};

Task<std::size_t> externally_resumed_task(ExternalResume& resume) {
    co_await resume.wait();
    co_return Runtime::current_worker();
}

Task<std::size_t> externally_resumed_yielding_task(
    ExternalResume& resume, unsigned yield_count) {
    co_await resume.wait();
    const std::size_t worker = Runtime::current_worker();
    for (unsigned yield = 0; yield < yield_count; ++yield) {
        auto yielded = co_await Runtime::yield();
        if (!yielded || Runtime::current_worker() != worker) {
            co_return orchfs::async::detail::no_worker;
        }
    }
    co_return worker;
}

Task<std::size_t> externally_resumed_signaling_task(
    ExternalResume& resume, std::atomic<bool>& returning) {
    co_await resume.wait();
    returning.store(true, std::memory_order_release);
    returning.notify_all();
    co_return Runtime::current_worker();
}

Task<void> watchdog_blocking_task() {
    std::this_thread::sleep_for(5s);
    co_return;
}

Task<Result<orchfs::async::RangePermit>> acquire_in_nested_task(
    RangeArbiter& arbiter) {
    auto acquired = co_await arbiter.acquire(0, 1, RangeMode::write);
    if (!acquired) {
        co_return Result<orchfs::async::RangePermit>::failure(
            acquired.error());
    }
    co_return Result<orchfs::async::RangePermit>::success(
        std::move(acquired).value());
}

Task<Result<void>> returned_permit_survives_suspend(
    RangeArbiter& arbiter, ExternalResume& while_pinned,
    ExternalResume& after_release,
    std::atomic<std::size_t>& pinned_worker) {
    auto acquired = co_await acquire_in_nested_task(arbiter);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    const std::size_t owner = Runtime::current_worker();
    pinned_worker.store(owner, std::memory_order_release);
    co_await while_pinned.wait();
    if (Runtime::current_worker() != owner) {
        co_return Result<void>::failure(Errc::pinned_to_worker);
    }
    auto released = co_await permit.release();
    if (!released) {
        co_return released;
    }
    co_await after_release.wait();
    if (Runtime::current_worker() == owner) {
        co_return Result<void>::failure(Errc::pinned_to_worker);
    }
    co_return Result<void>::success();
}

Task<Result<void>> externally_resumed_while_pinned(
    RangeArbiter& arbiter, ExternalResume& resume,
    std::atomic<std::size_t>& pinned_worker) {
    auto acquired = co_await arbiter.acquire(0, 1, RangeMode::write);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    const std::size_t owner = Runtime::current_worker();
    pinned_worker.store(owner, std::memory_order_release);
    co_await resume.wait();
    if (Runtime::current_worker() != owner) {
        co_return Result<void>::failure(Errc::pinned_to_worker);
    }
    co_return co_await permit.release();
}

Task<Result<void>> nested_external_suspend(
    ExternalResume& resume, std::size_t expected_worker) {
    co_await resume.wait();
    if (Runtime::current_worker() != expected_worker) {
        co_return Result<void>::failure(Errc::pinned_to_worker);
    }
    co_return Result<void>::success();
}

Task<Result<void>> nested_while_parent_pinned(
    RangeArbiter& arbiter, ExternalResume& resume,
    std::atomic<std::size_t>& pinned_worker) {
    auto acquired = co_await arbiter.acquire(0, 1, RangeMode::write);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    const std::size_t owner = Runtime::current_worker();
    pinned_worker.store(owner, std::memory_order_release);
    auto nested = co_await nested_external_suspend(resume, owner);
    if (!nested) {
        auto released = co_await permit.release();
        (void)released;
        co_return nested;
    }
    co_return co_await permit.release();
}

Task<Result<void>> discard_release_awaiter(RangeArbiter& arbiter) {
    auto acquired = co_await arbiter.acquire(0, 1, RangeMode::write);
    if (!acquired) {
        co_return Result<void>::failure(acquired.error());
    }
    auto permit = std::move(acquired).value();
    [[maybe_unused]] auto abandoned = permit.release();
    co_return Result<void>::success();
}

struct RuntimePollProbe {
    Runtime* runtime{};
    std::size_t worker{};
    std::atomic<unsigned> calls{0};
    std::atomic<bool> busy{true};
    std::atomic<bool> wrong_worker{false};

    static Runtime::PollState poll(void* context) noexcept {
        auto& probe = *static_cast<RuntimePollProbe*>(context);
        if (Runtime::current() != probe.runtime ||
            Runtime::current_worker() != probe.worker) {
            probe.wrong_worker.store(true, std::memory_order_release);
        }
        const unsigned call =
            probe.calls.fetch_add(1, std::memory_order_acq_rel) + 1;
        if (call == 1) {
            return Runtime::PollState::progress;
        }
        return probe.busy.load(std::memory_order_acquire)
                   ? Runtime::PollState::busy
                   : Runtime::PollState::idle;
    }
};

struct ParkGuardProbe {
    Runtime* runtime{};
    std::size_t worker{};
    std::atomic<unsigned> polls{0};
    std::atomic<unsigned> arms{0};
    std::atomic<unsigned> disarms{0};
    std::atomic<bool> veto{false};
    std::atomic<bool> wrong_worker{false};
    std::atomic<bool> thread_captured{false};
    pthread_t thread{};

    void observe_worker() noexcept {
        if (Runtime::current() != runtime ||
            Runtime::current_worker() != worker) {
            wrong_worker.store(true, std::memory_order_release);
        }
    }

    static Runtime::PollState poll(void* context) noexcept {
        auto& probe = *static_cast<ParkGuardProbe*>(context);
        probe.observe_worker();
        if (!probe.thread_captured.load(std::memory_order_acquire)) {
            probe.thread = ::pthread_self();
            probe.thread_captured.store(true, std::memory_order_release);
        }
        probe.polls.fetch_add(1, std::memory_order_acq_rel);
        return Runtime::PollState::idle;
    }

    static Runtime::PollState park(void* context,
                                   Runtime::ParkAction action) noexcept {
        auto& probe = *static_cast<ParkGuardProbe*>(context);
        probe.observe_worker();
        if (action == Runtime::ParkAction::disarm) {
            probe.disarms.fetch_add(1, std::memory_order_acq_rel);
            return Runtime::PollState::idle;
        }
        probe.arms.fetch_add(1, std::memory_order_acq_rel);
        return probe.veto.load(std::memory_order_acquire)
                   ? Runtime::PollState::busy
                   : Runtime::PollState::idle;
    }
};

void test_park_guard() {
    RuntimeOptions options;
    options.worker_count = 2;
    options.spin_before_park = 0;
    auto created = Runtime::create(std::move(options));
    check(static_cast<bool>(created), "park guard runtime create");
    auto runtime = std::move(created).value();

    ParkGuardProbe probe{.runtime = runtime.get(), .worker = 1};
    auto registered = runtime->register_poller(
        probe.worker, ParkGuardProbe::poll, &probe, ParkGuardProbe::park);
    check(static_cast<bool>(registered), "park guard poller registration");
    auto registration = std::move(registered).value();

    wait_until([&] { return probe.thread_captured.load(); },
               "park guard poller did not run");
    // The consenting guard arms before every park and disarms on each resume;
    // the bounded park timeout keeps that cycle turning.
    wait_until([&] {
        return probe.arms.load() >= 1 && probe.disarms.load() >= 1;
    }, "park guard did not arm and disarm around a park");
    check(!probe.wrong_worker.load(), "park guard ran on wrong worker");

    const pthread_t worker_thread = probe.thread;
    const unsigned arms_before = probe.arms.load();
    const unsigned disarms_before = probe.disarms.load();
    const auto consent_before = thread_cpu_time(worker_thread);
    std::this_thread::sleep_for(200ms);
    const auto consent_after = thread_cpu_time(worker_thread);
    check(consent_after - consent_before < 50ms,
          "consenting worker busy-spun instead of parking");
    check(probe.arms.load() > arms_before && probe.disarms.load() > disarms_before,
          "consenting worker did not re-arm and disarm across parks");

    // A vetoing guard must keep its worker awake and polling.
    probe.veto.store(true, std::memory_order_release);
    check(runtime->notify(probe.worker), "park guard veto wake");
    std::this_thread::sleep_for(20ms);
    const unsigned polls_before = probe.polls.load();
    const auto veto_before = thread_cpu_time(worker_thread);
    std::this_thread::sleep_for(200ms);
    const auto veto_after = thread_cpu_time(worker_thread);
    check(veto_after - veto_before > 50ms,
          "vetoing worker parked instead of polling");
    check(probe.polls.load() - polls_before > 1000,
          "vetoing worker stopped polling");

    registration.reset();
    check(static_cast<bool>(runtime->join()), "park guard runtime join");
}

struct WakeSourceProbe {
    Runtime* runtime{};
    std::size_t partner{};
    std::atomic<unsigned> polls{0};
    std::atomic<unsigned> arms{0};
    std::atomic<bool> handoff_requested{false};

    static Runtime::PollState poll_target(void* context) noexcept {
        auto& probe = *static_cast<WakeSourceProbe*>(context);
        probe.polls.fetch_add(1, std::memory_order_acq_rel);
        return Runtime::PollState::idle;
    }

    // Stands in for a device submission handed to a qpair that another worker
    // owns: the work is published on this worker and the owner is notified.
    static Runtime::PollState poll_submitter(void* context) noexcept {
        auto& probe = *static_cast<WakeSourceProbe*>(context);
        if (probe.handoff_requested.exchange(false, std::memory_order_acq_rel)) {
            (void)probe.runtime->notify(probe.partner);
            return Runtime::PollState::progress;
        }
        return Runtime::PollState::idle;
    }

    static Runtime::PollState park(void* context,
                                   Runtime::ParkAction action) noexcept {
        auto& probe = *static_cast<WakeSourceProbe*>(context);
        if (action == Runtime::ParkAction::arm) {
            probe.arms.fetch_add(1, std::memory_order_acq_rel);
        }
        return Runtime::PollState::idle;
    }
};

// Waits without sleeping so the measurement reflects the wakeup itself rather
// than a polling interval. Returns the elapsed time even on timeout.
template <typename Predicate>
[[nodiscard]] std::chrono::nanoseconds spin_until(
    Predicate&& predicate, std::chrono::nanoseconds limit) {
    const auto start = std::chrono::steady_clock::now();
    for (;;) {
        const auto elapsed = std::chrono::steady_clock::now() - start;
        if (predicate() || elapsed >= limit) {
            return elapsed;
        }
    }
}

// Catches the worker on the way into a fresh park so the measurement that
// follows has the whole park timeout left to run against.
void wait_for_fresh_park(WakeSourceProbe& probe, std::string_view message) {
    const unsigned arms_before = probe.arms.load(std::memory_order_acquire);
    wait_until(
        [&] { return probe.arms.load(std::memory_order_acquire) > arms_before; },
        message);
}

void test_wake_source() {
    // The park timeout bounds every lost wakeup, so a broken doorbell shows up
    // only as latency. Stretching that timeout well past the scheduling noise
    // of a working wakeup keeps the two apart even on a loaded machine.
    constexpr auto kParkTimeout = 200ms;
    constexpr auto kPromptLimit = kParkTimeout / 4;

    RuntimeOptions options;
    options.worker_count = 2;
    options.spin_before_park = 0;
    options.park_timeout = kParkTimeout;
    auto created = Runtime::create(std::move(options));
    check(static_cast<bool>(created), "wake source runtime create");
    auto runtime = std::move(created).value();

    const int doorbell = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    check(doorbell >= 0, "wake source eventfd create");

    WakeSourceProbe target{.runtime = runtime.get()};
    WakeSourceProbe submitter{.runtime = runtime.get(), .partner = 1};
    auto target_registered = runtime->register_poller(
        1, WakeSourceProbe::poll_target, &target, WakeSourceProbe::park);
    check(static_cast<bool>(target_registered), "wake source poller register");
    auto target_registration = std::move(target_registered).value();
    auto submitter_registered = runtime->register_poller(
        0, WakeSourceProbe::poll_submitter, &submitter, WakeSourceProbe::park);
    check(static_cast<bool>(submitter_registered),
          "wake source submitter register");
    auto submitter_registration = std::move(submitter_registered).value();

    check(runtime->register_wake_source(doorbell, 1),
          "wake source registration");

    for (unsigned attempt = 0; attempt < 4; ++attempt) {
        wait_for_fresh_park(target, "wake source park before doorbell");
        const unsigned polls_before = target.polls.load();
        constexpr std::uint64_t one = 1;
        check(::write(doorbell, &one, sizeof(one)) ==
                  static_cast<ssize_t>(sizeof(one)),
              "doorbell write");
        const auto latency = spin_until(
            [&] { return target.polls.load() > polls_before; },
            2 * kParkTimeout);
        check(latency < kPromptLimit,
              "doorbell wake fell back to the park timeout");
    }

    // A parked worker must also be reachable from another worker's poller,
    // which is how a cross-worker device submission reaches its qpair owner.
    for (unsigned attempt = 0; attempt < 4; ++attempt) {
        wait_for_fresh_park(target, "wake source park before handoff");
        const unsigned polls_before = target.polls.load();
        submitter.handoff_requested.store(true, std::memory_order_release);
        check(runtime->notify(0), "cross-worker submitter wake");
        const auto latency = spin_until(
            [&] { return target.polls.load() > polls_before; },
            2 * kParkTimeout);
        check(latency < kPromptLimit,
              "cross-worker wake fell back to the park timeout");
    }

    runtime->unregister_wake_source(doorbell);
    check(::close(doorbell) == 0, "wake source eventfd close");
    target_registration.reset();
    submitter_registration.reset();
    check(static_cast<bool>(runtime->join()), "wake source runtime join");
}

struct DrainWakeProbe {
    Runtime* runtime{};
    ExternalResume* owner_local_external{};
    std::atomic<bool> owner_local_armed{false};
    std::atomic<bool> owner_local_attempted{false};
    std::atomic<bool> owner_local_accepted{false};
    std::atomic<bool> root_returning{false};
    std::atomic<bool> hold_worker_one{false};
    std::atomic<bool> worker_one_held{false};
    std::atomic<bool> release_worker_one{false};
    std::atomic<bool> worker_one_after_root{false};
    std::atomic<bool> release_after_root{false};
    std::atomic<bool> coordinator_gate_claimed{false};
    std::atomic<bool> coordinator_held{false};
    std::atomic<bool> release_coordinator{false};
    std::atomic<std::int64_t> final_release_ns{0};
    std::atomic<std::int64_t> coordinator_observed_ns{0};

    static std::int64_t now_ns() noexcept {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
    }

    static Runtime::PollState poll_coordinator(void* context) noexcept {
        auto& probe = *static_cast<DrainWakeProbe*>(context);
        if (!probe.root_returning.load(std::memory_order_acquire)) {
            return Runtime::PollState::idle;
        }
        bool expected = false;
        if (probe.coordinator_gate_claimed.compare_exchange_strong(
                expected, true, std::memory_order_acq_rel)) {
            probe.coordinator_held.store(true, std::memory_order_release);
            probe.coordinator_held.notify_one();
            while (!probe.release_coordinator.load(
                std::memory_order_acquire)) {
                probe.release_coordinator.wait(false,
                                               std::memory_order_acquire);
            }
        }
        if (probe.final_release_ns.load(std::memory_order_acquire) != 0) {
            std::int64_t unset = 0;
            probe.coordinator_observed_ns.compare_exchange_strong(
                unset, now_ns(), std::memory_order_release,
                std::memory_order_relaxed);
            probe.coordinator_observed_ns.notify_one();
        }
        return Runtime::PollState::idle;
    }

    static Runtime::PollState poll_worker(void* context) noexcept {
        auto& probe = *static_cast<DrainWakeProbe*>(context);
        if (probe.owner_local_armed.load(std::memory_order_acquire) &&
            !probe.owner_local_attempted.load(std::memory_order_acquire)) {
            auto coroutine = probe.owner_local_external->take();
            if (coroutine) {
                probe.owner_local_accepted.store(
                    probe.runtime->schedule(coroutine, 1),
                    std::memory_order_release);
                probe.owner_local_attempted.store(true,
                                                  std::memory_order_release);
                probe.owner_local_attempted.notify_one();
                return Runtime::PollState::progress;
            }
        }
        if (probe.hold_worker_one.load(std::memory_order_acquire) &&
            !probe.release_worker_one.load(std::memory_order_acquire)) {
            probe.worker_one_held.store(true, std::memory_order_release);
            probe.worker_one_held.notify_one();
            while (!probe.release_worker_one.load(
                std::memory_order_acquire)) {
                probe.release_worker_one.wait(false,
                                              std::memory_order_acquire);
            }
        }
        if (probe.root_returning.load(std::memory_order_acquire) &&
            !probe.release_after_root.load(std::memory_order_acquire)) {
            probe.worker_one_after_root.store(true,
                                              std::memory_order_release);
            probe.worker_one_after_root.notify_one();
            while (!probe.release_after_root.load(
                std::memory_order_acquire)) {
                probe.release_after_root.wait(false,
                                             std::memory_order_acquire);
            }
        }
        return Runtime::PollState::idle;
    }
};

void require_ok(Result<Result<void>> outer, std::string_view message) {
    check(static_cast<bool>(outer), message);
    auto inner = std::move(outer).value();
    check(static_cast<bool>(inner), message);
}

struct CapturedChild {
    int status{};
    bool timed_out{};
    std::string stderr_output;
};

template <typename Function>
CapturedChild run_captured_child(Function&& function) {
    int stderr_pipe[2];
    check(::pipe(stderr_pipe) == 0, "watchdog capture pipe");
    const pid_t child = ::fork();
    check(child >= 0, "watchdog capture fork");
    if (child == 0) {
        ::close(stderr_pipe[0]);
        if (::dup2(stderr_pipe[1], STDERR_FILENO) < 0) {
            _exit(110);
        }
        ::close(stderr_pipe[1]);
        const rlimit no_core{.rlim_cur = 0, .rlim_max = 0};
        (void)::setrlimit(RLIMIT_CORE, &no_core);
        _exit(function());
    }

    ::close(stderr_pipe[1]);
    CapturedChild result;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    for (;;) {
        const pid_t waited = ::waitpid(child, &result.status, WNOHANG);
        if (waited == child) {
            break;
        }
        if (waited < 0 && errno != EINTR) {
            ::close(stderr_pipe[0]);
            fail("watchdog child wait");
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            result.timed_out = true;
            (void)::kill(child, SIGKILL);
            while (::waitpid(child, &result.status, 0) < 0 && errno == EINTR) {
            }
            break;
        }
        std::this_thread::sleep_for(5ms);
    }

    std::array<char, 1024> buffer{};
    for (;;) {
        const ssize_t count =
            ::read(stderr_pipe[0], buffer.data(), buffer.size());
        if (count > 0) {
            result.stderr_output.append(buffer.data(),
                                        static_cast<std::size_t>(count));
            continue;
        }
        if (count < 0 && errno == EINTR) {
            continue;
        }
        check(count == 0, "watchdog stderr read");
        break;
    }
    ::close(stderr_pipe[0]);
    return result;
}

int targeted_runtime_wakeups_child() {
    RuntimeOptions options;
    options.worker_count = 2;
    options.spin_before_park = 0;
    auto created = Runtime::create(std::move(options));
    check(static_cast<bool>(created), "targeted-wake runtime create");
    auto runtime = std::move(created).value();

    ExternalResume owner_local_external;
    DrainWakeProbe probe{
        .runtime = runtime.get(),
        .owner_local_external = &owner_local_external,
    };
    auto coordinator_registered = runtime->register_poller(
        0, DrainWakeProbe::poll_coordinator, &probe);
    auto worker_registered =
        runtime->register_poller(1, DrainWakeProbe::poll_worker, &probe);
    check(coordinator_registered && worker_registered,
          "targeted-wake poller registration");
    auto coordinator_registration =
        std::move(coordinator_registered).value();
    auto worker_registration = std::move(worker_registered).value();

    // The worker-1 poller resumes a root onto its own local FIFO. Completion
    // proves that suppressing the owner-local self-wake cannot strand work.
    auto owner_local_root =
        runtime->submit(externally_resumed_task(owner_local_external));
    check(static_cast<bool>(owner_local_root), "owner-local root submit");
    wait_until([&] { return owner_local_external.ready(); },
               "owner-local root suspension");
    probe.owner_local_armed.store(true, std::memory_order_release);
    check(runtime->notify(1), "owner-local poller notification");
    auto owner_local_result = std::move(owner_local_root).value().join();
    check(owner_local_result && owner_local_result.value() == 1 &&
              probe.owner_local_attempted.load(std::memory_order_acquire) &&
              probe.owner_local_accepted.load(std::memory_order_acquire),
          "poller owner-local scheduling");

    // Round robin now assigns this suspended root to worker 1. Queue its
    // resume followed by a non-root item, then stop between their completions.
    ExternalResume external;
    auto controlled = runtime->submit(externally_resumed_signaling_task(
        external, probe.root_returning));
    check(static_cast<bool>(controlled), "drain-wake root submit");
    wait_until([&] { return external.ready(); }, "drain-wake root suspension");
    probe.hold_worker_one.store(true, std::memory_order_release);
    check(runtime->notify(1), "drain-wake worker notification");
    wait_until(
        [&] { return probe.worker_one_held.load(std::memory_order_acquire); },
        "drain-wake worker gate");

    runtime->request_stop();
    check(runtime->schedule(external.take(), 1) &&
              runtime->schedule(std::noop_coroutine(), 1),
          "drain-wake FIFO publication");
    probe.release_worker_one.store(true, std::memory_order_release);
    probe.release_worker_one.notify_one();
    wait_until(
        [&] {
            return probe.worker_one_after_root.load(std::memory_order_acquire);
        },
        "drain-wake post-root gate");
    wait_until(
        [&] { return probe.coordinator_held.load(std::memory_order_acquire); },
        "drain-wake coordinator gate");
    auto controlled_result = std::move(controlled).value().join();
    check(controlled_result && controlled_result.value() == 1,
          "drain-wake root completion");

    // Worker 0 now rejects scheduled_items == 1 and enters a fresh 10 ms
    // futex wait. The final non-root item must wake it before that timeout.
    probe.release_coordinator.store(true, std::memory_order_release);
    probe.release_coordinator.notify_one();
    std::this_thread::sleep_for(1ms);
    const std::int64_t released_at = DrainWakeProbe::now_ns();
    probe.final_release_ns.store(released_at, std::memory_order_release);
    probe.release_after_root.store(true, std::memory_order_release);
    probe.release_after_root.notify_one();
    wait_until(
        [&] {
            return probe.coordinator_observed_ns.load(
                       std::memory_order_acquire) != 0;
        },
        "drain-wake coordinator observation");
    const std::int64_t wake_latency =
        probe.coordinator_observed_ns.load(std::memory_order_acquire) -
        released_at;
    const auto prompt_limit =
        std::chrono::duration_cast<std::chrono::nanoseconds>(5ms).count();
    check(wake_latency >= 0 && wake_latency < prompt_limit,
          "final scheduled item relied on futex timeout");
    check(static_cast<bool>(runtime->join()), "drain-wake runtime join");
    coordinator_registration.reset();
    worker_registration.reset();
    runtime.reset();

    // Exercise the blocking-root completion path during shutdown as well as
    // repeated owner-local yield requeueing with no self-wake.
    RuntimeOptions blocking_options;
    blocking_options.worker_count = 2;
    blocking_options.spin_before_park = 0;
    auto blocking_created = Runtime::create(std::move(blocking_options));
    check(static_cast<bool>(blocking_created), "blocking-wake runtime create");
    auto blocking_runtime = std::move(blocking_created).value();
    auto primed = blocking_runtime->submit(answer_task());
    check(static_cast<bool>(primed), "blocking-wake prime submit");
    auto primed_result = std::move(primed).value().join();
    check(primed_result && primed_result.value() == 42,
          "blocking-wake prime completion");

    ExternalResume blocking_external;
    std::atomic<bool> blocking_done{false};
    std::atomic<bool> blocking_ok{false};
    std::thread caller([&] {
        auto result = blocking_runtime->block_on(
            externally_resumed_yielding_task(blocking_external, 64));
        blocking_ok.store(result && result.value() == 1,
                          std::memory_order_release);
        blocking_done.store(true, std::memory_order_release);
    });
    wait_until([&] { return blocking_external.ready(); },
               "blocking-wake root suspension");
    blocking_runtime->request_stop();
    std::this_thread::sleep_for(25ms);
    check(blocking_runtime->schedule(blocking_external.take(), 1),
          "blocking-wake completion schedule");
    wait_until(
        [&] { return blocking_done.load(std::memory_order_acquire); },
        "blocking-wake completion");
    caller.join();
    check(blocking_ok.load(std::memory_order_acquire),
          "blocking-wake result");
    check(static_cast<bool>(blocking_runtime->join()),
          "blocking-wake runtime join");
    return 0;
}

void test_targeted_runtime_wakeups() {
    const auto child = run_captured_child(targeted_runtime_wakeups_child);
    check(!child.timed_out, "targeted-wake child timed out");
    check(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0,
          "targeted-wake child failed");
}

int normal_watchdog_child() {
    RuntimeOptions options;
    options.worker_count = 1;
    options.spin_before_park = 0;
    options.watchdog_interval = 5ms;
    options.watchdog_stall_timeout = 25ms;
    options.watchdog_shutdown_timeout = 50ms;
    options.watchdog_abort_on_shutdown_timeout = true;
    auto created = Runtime::create(std::move(options));
    if (!created) {
        return 120;
    }
    auto runtime = std::move(created).value();
    ExternalResume external;
    auto submitted = runtime->submit(externally_resumed_task(external));
    if (!submitted) {
        return 121;
    }
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (!external.ready()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return 122;
        }
        std::this_thread::sleep_for(1ms);
    }

    // pending_roots stays nonzero while every poll_epoch is parked. With no
    // scheduled work this is healthy and must not be diagnosed as a stall.
    std::this_thread::sleep_for(100ms);
    if (!runtime->schedule(external.take(), 0)) {
        return 123;
    }
    auto joined_root = std::move(submitted).value().join();
    if (!joined_root || joined_root.value() != 0) {
        return 124;
    }
    runtime->request_stop();
    if (!runtime->join()) {
        return 125;
    }
    return 0;
}

int stalled_watchdog_child() {
    RuntimeOptions options;
    options.worker_count = 1;
    options.spin_before_park = 0;
    options.watchdog_interval = 5ms;
    options.watchdog_stall_timeout = 25ms;
    options.watchdog_shutdown_timeout = 75ms;
    options.watchdog_abort_on_shutdown_timeout = true;
    auto created = Runtime::create(std::move(options));
    if (!created) {
        return 130;
    }
    auto runtime = std::move(created).value();
    auto submitted = runtime->submit(watchdog_blocking_task());
    if (!submitted) {
        return 131;
    }
    runtime->request_stop();
    (void)runtime->join();
    return 132;
}

void test_runtime_watchdog() {
    const auto healthy = run_captured_child(normal_watchdog_child);
    check(!healthy.timed_out, "healthy watchdog child timed out");
    check(WIFEXITED(healthy.status) && WEXITSTATUS(healthy.status) == 0,
          "healthy watchdog child failed");
    check(healthy.stderr_output.find("orchfs runtime watchdog") ==
              std::string::npos,
          "watchdog false positive for suspended root");

    const auto stalled = run_captured_child(stalled_watchdog_child);
    check(!stalled.timed_out, "stalled watchdog child timed out");
    check(WIFSIGNALED(stalled.status) && WTERMSIG(stalled.status) == SIGABRT,
          "shutdown watchdog did not abort");
    check(stalled.stderr_output.find("reason=worker-stall") !=
              std::string::npos,
          "watchdog omitted worker stall diagnostic");
    check(stalled.stderr_output.find("reason=shutdown-drain-timeout") !=
              std::string::npos,
          "watchdog omitted shutdown drain diagnostic");
    check(stalled.stderr_output.find("worker=0") != std::string::npos &&
              stalled.stderr_output.find("resume_active=1") !=
                  std::string::npos &&
              stalled.stderr_output.find("scheduled_items=1") !=
                  std::string::npos &&
              stalled.stderr_output.find("pending_roots=1") !=
                  std::string::npos,
          "watchdog diagnostic omitted stuck worker state");
}

} // namespace

int main() {
    std::vector<unsigned> parsed_cpus;
    check(!orchfs::async::detail::parse_cpu_list("3,7", parsed_cpus) &&
              parsed_cpus == std::vector<unsigned>{3, 7},
          "CPU list parse");
    check(orchfs::async::detail::parse_cpu_list("3,3", parsed_cpus) ==
              std::make_error_code(std::errc::invalid_argument) &&
              parsed_cpus == std::vector<unsigned>{3, 7},
          "duplicate CPU list rejection");

    cpu_set_t affinity;
    CPU_ZERO(&affinity);
    check(::sched_getaffinity(0, sizeof(affinity), &affinity) == 0,
          "read process affinity");
    unsigned first_cpu = 0;
    while (first_cpu < CPU_SETSIZE && !CPU_ISSET(first_cpu, &affinity)) {
        ++first_cpu;
    }
    check(first_cpu < CPU_SETSIZE, "non-empty process affinity");
    RuntimeOptions duplicate_cpu_options;
    duplicate_cpu_options.worker_count = 2;
    duplicate_cpu_options.cpu_set = {first_cpu, first_cpu};
    auto duplicate_cpu_runtime =
        Runtime::create(std::move(duplicate_cpu_options));
    check(!duplicate_cpu_runtime &&
              duplicate_cpu_runtime.error() ==
                  std::make_error_code(std::errc::invalid_argument),
          "duplicate Runtime CPU rejection");

    static_assert(!std::is_copy_constructible_v<Task<int>>);
    static_assert(!std::is_copy_constructible_v<JoinHandle<int>>);

    test_mpsc_inbox();
    test_targeted_runtime_wakeups();
    test_runtime_watchdog();
    test_park_guard();
    test_wake_source();

    const auto release_error =
        std::make_error_code(std::errc::operation_canceled);
    auto successful_operation = Result<int>::success(42);
    orchfs::async::detail::fold_range_lock_release(
        successful_operation, Result<void>::failure(release_error));
    check(!successful_operation &&
              successful_operation.error() == release_error,
          "range release overrides successful operation");
    const auto operation_error =
        std::make_error_code(std::errc::permission_denied);
    auto failed_operation = Result<int>::failure(operation_error);
    orchfs::async::detail::fold_range_lock_release(
        failed_operation, Result<void>::failure(release_error));
    check(!failed_operation && failed_operation.error() == operation_error,
          "range release preserves failed operation");

    std::atomic<unsigned> unobserved_errors{0};
    RuntimeOptions options;
    options.worker_count = 4;
    options.spin_before_park = 64;
    options.on_unobserved_error = [&](std::error_code error) {
        if (error == std::make_error_code(std::errc::io_error)) {
            unobserved_errors.fetch_add(1, std::memory_order_release);
        }
    };

    auto created = Runtime::create(std::move(options));
    check(static_cast<bool>(created), "runtime create");
    auto runtime = std::move(created).value();
    check(runtime->worker_count() == 4, "worker count");

    auto try_value = runtime->block_on(
        try_value_task(Result<int>::success(41)));
    check(try_value && try_value.value() &&
              try_value.value().value() == 42,
          "ORCHFS_TRY success");
    const auto denied = std::make_error_code(std::errc::permission_denied);
    auto try_failure = runtime->block_on(
        try_cross_type_task(Result<int>::failure(denied)));
    check(try_failure && !try_failure.value() &&
              try_failure.value().error() == denied,
          "ORCHFS_TRY cross-type failure");
    auto try_void_failure = runtime->block_on(
        try_void_task(Result<void>::failure(denied)));
    check(try_void_failure && !try_void_failure.value() &&
              try_void_failure.value().error() == denied,
          "ORCHFS_TRYV failure");
    for (std::size_t worker = 0; worker < runtime->worker_count(); ++worker) {
        auto cpu = runtime->worker_cpu(worker);
        check(static_cast<bool>(cpu), "worker CPU lookup");
    }

    RuntimePollProbe poll_probe{
        .runtime = runtime.get(),
        .worker = runtime->owner_for(0xfeedU),
    };
    auto registered = runtime->register_poller(
        poll_probe.worker, RuntimePollProbe::poll, &poll_probe);
    check(static_cast<bool>(registered), "worker poller registration");
    auto poll_registration = std::move(registered).value();
    wait_until([&] { return poll_probe.calls.load() >= 32; },
               "worker poller did not run");
    check(!poll_probe.wrong_worker.load(), "poller ran on wrong worker");
    poll_probe.busy.store(false, std::memory_order_release);
    poll_registration.reset();
    const unsigned calls_after_reset = poll_probe.calls.load();
    std::this_thread::sleep_for(20ms);
    check(poll_probe.calls.load() == calls_after_reset,
          "retired poller was called again");

    auto duplicate = Runtime::create();
    check(!duplicate &&
              duplicate.error() ==
                  orchfs::async::make_error_code(Errc::runtime_already_exists),
          "process-wide runtime uniqueness");

    auto answer = runtime->submit(answer_task());
    check(static_cast<bool>(answer), "answer submit");
    auto answer_result = std::move(answer.value()).join();
    check(answer_result && answer_result.value() == 42, "answer join");

    auto blocked_answer = runtime->block_on(answer_task());
    check(blocked_answer && blocked_answer.value() == 42,
          "blocking root bridge");
    std::atomic<unsigned> blocking_failures{0};
    std::vector<std::thread> blocking_callers;
    for (unsigned caller = 0; caller < 8; ++caller) {
        blocking_callers.emplace_back([&] {
            for (unsigned call = 0; call < 128; ++call) {
                auto result = runtime->block_on(answer_task());
                if (!result || result.value() != 42) {
                    blocking_failures.fetch_add(1,
                                                std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& caller : blocking_callers) {
        caller.join();
    }
    check(blocking_failures.load(std::memory_order_relaxed) == 0,
          "concurrent blocking root bridge");

    const std::size_t owner = runtime->owner_for(0x12345678U);
    auto owned = runtime->submit(owner_task(*runtime, owner));
    check(static_cast<bool>(owned), "owner task submit");
    auto owned_outer = std::move(owned.value()).join();
    check(static_cast<bool>(owned_outer), "owner task join");
    auto owned_inner = std::move(owned_outer).value();
    check(owned_inner && owned_inner.value() == owner, "schedule_on owner");

    RangeArbiter compatible_arbiter;
    std::atomic<unsigned> readers_entered{0};
    std::atomic<bool> release_readers{false};
    auto reader_one = runtime->submit(
        compatible_reader(compatible_arbiter, readers_entered,
                          release_readers));
    auto reader_two = runtime->submit(
        compatible_reader(compatible_arbiter, readers_entered,
                          release_readers));
    check(reader_one && reader_two, "compatible readers submit");
    wait_until([&] { return readers_entered.load() == 2; },
               "overlapping readers were not compatible");
    release_readers.store(true, std::memory_order_release);
    require_ok(std::move(reader_one.value()).join(), "reader one");
    require_ok(std::move(reader_two.value()).join(), "reader two");

    RangeArbiter phase_arbiter;
    std::atomic<bool> first_entered{false};
    std::atomic<bool> release_first{false};
    std::atomic<bool> writer_entered{false};
    std::atomic<bool> release_writer{false};
    std::atomic<bool> late_entered{false};
    std::atomic<unsigned> order{0};

    auto first = runtime->submit(
        leading_reader(phase_arbiter, first_entered, release_first));
    check(static_cast<bool>(first), "leading reader submit");
    wait_until([&] { return first_entered.load(); }, "leading reader enter");

    auto writer = runtime->submit(phased_writer(
        phase_arbiter, order, writer_entered, release_writer));
    check(static_cast<bool>(writer), "writer submit");
    wait_until([&] { return phase_arbiter.waiting_count() == 1; },
               "writer queue");

    auto late = runtime->submit(late_reader(phase_arbiter, order, late_entered));
    check(static_cast<bool>(late), "late reader submit");
    wait_until([&] { return phase_arbiter.waiting_count() == 2; },
               "late reader queue");

    release_first.store(true, std::memory_order_release);
    wait_until([&] { return writer_entered.load(); }, "writer handoff");
    check(!late_entered.load(), "late reader bypassed writer phase");
    release_writer.store(true, std::memory_order_release);
    wait_until([&] { return late_entered.load(); }, "late reader handoff");
    require_ok(std::move(first.value()).join(), "leading reader");
    require_ok(std::move(writer.value()).join(), "writer");
    require_ok(std::move(late.value()).join(), "late reader");

    RangeArbiter pin_arbiter;
    auto pinned = runtime->submit(pinning_task(*runtime, pin_arbiter));
    check(static_cast<bool>(pinned), "pinning task submit");
    require_ok(std::move(pinned.value()).join(), "pinning task");

    std::atomic<bool> detached_completed{false};
    {
        auto detached = runtime->submit(detached_task(detached_completed));
        check(static_cast<bool>(detached), "detached task submit");
    }
    wait_until([&] { return detached_completed.load(); },
               "dropped JoinHandle cancelled task");

    {
        auto unobserved = runtime->submit(unobserved_failure_task());
        check(static_cast<bool>(unobserved), "unobserved task submit");
    }
    wait_until([&] { return unobserved_errors.load() == 1; },
               "unobserved error callback");

    RangeArbiter external_pin_arbiter;
    ExternalResume pinned_external;
    std::atomic<std::size_t> external_pin_worker{
        orchfs::async::detail::no_worker};
    auto pinned_io = runtime->submit(externally_resumed_while_pinned(
        external_pin_arbiter, pinned_external, external_pin_worker));
    check(static_cast<bool>(pinned_io), "pinned external task submit");
    wait_until([&] { return pinned_external.ready(); },
               "pinned external suspension");
    const auto pinned_target =
        external_pin_worker.load(std::memory_order_acquire);
    check(runtime->schedule(pinned_external.take(), pinned_target),
          "pinned external completion schedule");
    require_ok(std::move(pinned_io.value()).join(),
               "pinned external completion");

    RangeArbiter nested_pin_arbiter;
    ExternalResume nested_external;
    std::atomic<std::size_t> nested_pin_worker{
        orchfs::async::detail::no_worker};
    auto nested_pinned = runtime->submit(nested_while_parent_pinned(
        nested_pin_arbiter, nested_external, nested_pin_worker));
    check(static_cast<bool>(nested_pinned), "nested pinned task submit");
    wait_until([&] { return nested_external.ready(); },
               "nested pinned suspension");
    const auto nested_target =
        nested_pin_worker.load(std::memory_order_acquire);
    const auto wrong_nested_target =
        (nested_target + 1) % runtime->worker_count();
    auto nested_coroutine = nested_external.take();
    check(!runtime->schedule(nested_coroutine, wrong_nested_target),
          "nested coroutine escaped parent pin");
    check(runtime->schedule(nested_coroutine, nested_target),
          "nested pinned completion schedule");
    require_ok(std::move(nested_pinned.value()).join(),
               "nested pinned completion");

    RangeArbiter returned_permit_arbiter;
    ExternalResume returned_permit_external;
    ExternalResume returned_permit_after_release;
    std::atomic<std::size_t> returned_permit_worker{
        orchfs::async::detail::no_worker};
    auto returned_permit = runtime->submit(returned_permit_survives_suspend(
        returned_permit_arbiter, returned_permit_external,
        returned_permit_after_release,
        returned_permit_worker));
    check(static_cast<bool>(returned_permit), "returned permit task submit");
    wait_until([&] { return returned_permit_external.ready(); },
               "returned permit external suspension");
    const auto returned_target =
        returned_permit_worker.load(std::memory_order_acquire);
    check(runtime->schedule(returned_permit_external.take(), returned_target),
          "returned permit completion schedule");
    wait_until([&] { return returned_permit_after_release.ready(); },
               "returned permit release suspension");
    const auto unpinned_target =
        (returned_target + 1) % runtime->worker_count();
    check(runtime->schedule(returned_permit_after_release.take(),
                            unpinned_target),
          "returned permit left a stale parent pin");
    require_ok(std::move(returned_permit.value()).join(),
               "returned nested permit completion");

    // fork() preserves the parent's singleton pointer but none of its worker
    // threads. The child must abandon that inherited Runtime and create a new
    // process-local one without disturbing the still-live parent instance.
    const pid_t child = ::fork();
    check(child >= 0, "runtime fork");
    if (child == 0) {
        RuntimeOptions child_options;
        child_options.worker_count = 1;
        auto child_created = Runtime::create(std::move(child_options));
        if (!child_created) {
            _exit(20);
        }
        auto child_runtime = std::move(child_created).value();
        auto child_answer = child_runtime->submit(answer_task());
        if (!child_answer) {
            _exit(21);
        }
        auto child_joined = std::move(child_answer).value().join();
        if (!child_joined || child_joined.value() != 42) {
            _exit(22);
        }
        child_runtime->request_stop();
        if (!child_runtime->join()) {
            _exit(23);
        }
        child_runtime.reset();
        _exit(0);
    }
    int child_status = 0;
    check(::waitpid(child, &child_status, 0) == child,
          "runtime child wait");
    check(WIFEXITED(child_status) && WEXITSTATUS(child_status) == 0,
          "runtime child recreate after fork");

    // release() transfers ownership into its awaiter. Discarding that awaiter
    // must fail fast instead of silently retaining the active range and pin.
    const pid_t release_child = ::fork();
    check(release_child >= 0, "release awaiter fork");
    if (release_child == 0) {
        std::set_terminate([] { _exit(24); });
        RuntimeOptions child_options;
        child_options.worker_count = 1;
        auto child_created = Runtime::create(std::move(child_options));
        if (!child_created) {
            _exit(25);
        }
        auto child_runtime = std::move(child_created).value();
        RangeArbiter child_arbiter;
        auto submitted =
            child_runtime->submit(discard_release_awaiter(child_arbiter));
        if (!submitted) {
            _exit(26);
        }
        (void)std::move(submitted).value().join();
        _exit(27);
    }
    int release_child_status = 0;
    check(::waitpid(release_child, &release_child_status, 0) == release_child,
          "release awaiter child wait");
    check(WIFEXITED(release_child_status) &&
              WEXITSTATUS(release_child_status) == 24,
          "discarded release awaiter did not terminate");

    ExternalResume external;
    auto externally_resumed = runtime->submit(externally_resumed_task(external));
    check(static_cast<bool>(externally_resumed), "external task submit");
    wait_until([&] { return external.ready(); }, "external suspension");

    runtime->request_stop();
    auto rejected = runtime->submit(answer_task());
    check(!rejected &&
              rejected.error() ==
                  orchfs::async::make_error_code(Errc::runtime_stopping),
          "submit after stop");

    const std::size_t completion_worker = runtime->owner_for(0xabcU);
    check(runtime->schedule(external.take(), completion_worker),
          "completion schedule during drain");
    auto external_result = std::move(externally_resumed.value()).join();
    check(external_result && external_result.value() == completion_worker,
          "directed completion worker");

    auto joined = runtime->join();
    check(static_cast<bool>(joined), "runtime join");
    check(!runtime->schedule(std::noop_coroutine()),
          "schedule accepted after join");

    // A stopped Runtime with an outstanding external completion must park its
    // idle workers.  Sampling the worker's own CPU clock makes this independent
    // of scheduler latency on the test thread: the historical stop predicate
    // returned immediately forever and consumed essentially the whole sample
    // interval in this state.
    runtime.reset();
    RuntimeOptions parked_options;
    parked_options.worker_count = 1;
    parked_options.spin_before_park = 0;
    auto parked_created = Runtime::create(std::move(parked_options));
    check(static_cast<bool>(parked_created), "parked runtime create");
    auto parked_runtime = std::move(parked_created).value();
    ExternalResume parked_external;
    auto parked_root =
        parked_runtime->submit(externally_resumed_task(parked_external));
    check(static_cast<bool>(parked_root), "parked root submit");
    wait_until([&] { return parked_external.ready(); },
               "parked root external suspension");
    const pthread_t parked_worker = parked_external.worker_thread();
    parked_runtime->request_stop();
    const auto parked_cpu_before = thread_cpu_time(parked_worker);
    std::this_thread::sleep_for(500ms);
    const auto parked_cpu_after = thread_cpu_time(parked_worker);
    check(parked_cpu_after - parked_cpu_before < 100ms,
          "stopped worker busy-spun while awaiting external completion");
    check(parked_runtime->schedule(parked_external.take(), 0),
          "parked completion schedule during drain");
    auto parked_result = std::move(parked_root.value()).join();
    check(parked_result && parked_result.value() == 0,
          "parked external completion worker");
    check(static_cast<bool>(parked_runtime->join()), "parked runtime join");
    parked_runtime.reset();

    // A stopped Runtime closes completion admission when the final worker
    // observes a fully drained scheduler, not later when join() publishes its
    // result.  Repeatedly yield admission to the worker so this also exercises
    // the schedule-vs-final-exit race: the historical implementation kept
    // returning true after the worker had already exited and stranded every
    // subsequently accepted coroutine.
    RuntimeOptions drain_options;
    drain_options.worker_count = 1;
    drain_options.spin_before_park = 0;
    auto drain_created = Runtime::create(std::move(drain_options));
    check(static_cast<bool>(drain_created), "drain runtime create");
    auto drain_runtime = std::move(drain_created).value();
    drain_runtime->request_stop();
    bool admission_closed = false;
    const auto admission_deadline = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < admission_deadline) {
        if (!drain_runtime->schedule(std::noop_coroutine())) {
            admission_closed = true;
            break;
        }
        std::this_thread::sleep_for(100us);
    }
    check(admission_closed, "schedule admitted work after final worker exit");
    check(static_cast<bool>(drain_runtime->join()), "drain runtime join");

    std::cout << "async runtime tests passed\n";
    return 0;
}
