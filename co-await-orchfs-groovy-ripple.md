# OrchFS 异步架构遗留问题优化计划

## Context

OrchFS 已完成从同步 LibFS（pthread 线程池 + 内核 pread/pwrite）到异步架构（LibFS 代理 + 多 lane SHM SQ/CQ + KFS 协程 Runtime + SPDK）的重构。大块对齐 I/O 已超过同步版（1.1x–1.39x），元数据并发大幅改善，旧线程池死锁被消除。但对比 sync-fair 基线仍有明确回退与遗留问题，本计划针对这些问题给出优化方案。

### 已确认的范围与约束（用户决策）

- **性能方向（全部纳入）**：
  1. 小 I/O IPC 固定开销（4 KiB 仅 0.394x，RTT ~10 µs vs ~2.5 µs）
  2. 非对齐写 RMW（64 KiB 非对齐仅 ~0.405x）
  3. 大写数据放置 / NVM strata（多线程大写 async 3.3–3.8 vs sync 4.6–5.5 GiB/s）
  4. listdir 扩展性（16 线程几乎无提升，p99 0.52 ms → 10.76 ms）
- **持久化语义**：改为**可配置，默认 POSIX**——write 返回即可见但不保证持久，fsync 负责持久化；提供选项恢复当前的逐写持久化语义。
- **稳健性项（纳入）**：协程运行时 watchdog；migration 路径补显式 device flush 使其继承 foreground 的 durability 保证。

### 验证口径

- 性能比较继续使用 sync-fair 基线（同步版补 O_DIRECT + 真实 fsync）。
- 复用 benchmark-results/ 下既有微基准与 filebench / LevelDB 负载矩阵做回归验证。

## 探索发现

### 服务端写管线（已完成）

块几何：block 32 KiB，page 4 KiB，8 pages/block。

**写请求各阶段**（`Async/kfs_coroutine_core.cpp` 中 `write_unlocked`）：schedule 到 inode-owner worker → RangeArbiter 写锁 → plan/分类各 block（SSD 全块 / SSD 部分块 RMW / NVM 页写 / STRATA overlay）→ SSD 阶段（read_batch 边界块 + write_batch，≥256 KiB 时对齐写与边界读并行）→ 可选 `device_.flush()` → PMEM 阶段（non-temporal store + sfence）→ journal commit。**成功返回前等待全部三层持久化**——这是逐写持久化语义的实现位置。

**非对齐写的三条路径**：
- `DirectSsdMerge`（>32 KiB 大写的头尾部分块）：读整块 → memcpy 合并 → 写回，保持 SSD 映射。这是 0.405x 的主因，也是与旧同步版的关键差异——旧版 `strata_write` 总是把部分覆盖的 SSD 块提升为 STRATA、先落 NVM staging；当前大写路径改为直接 SSD RMW，数据更早进 SSD（即大写 placement 回退的根源）。
- STRATA/NVM overlay staging（≤32 KiB 的小部分覆盖）：已存在的"吸收非对齐尾部"机制——NVM overlay 页 + 每页最多 12 个 segment 描述符，累计 ≥6 个完整页才下刷 SSD，segment 表满才做 MergePage RMW。可复用。
- SPDK 层 sub-LBA RMW + `DmaBouncePool`（`KernelFS/spdk_nvme_backend.cpp`）。

**数据放置策略**（`LibFS/kfs_data_plan.c` 的 `append_blocks`）：append 时完整前导块进 SSD、尾部部分块分配 NVM 页（与旧同步版逐字节一致）；虚拟叶块写满 8 页后 `add_migrate_node` 排队迁移。差异只在 overwrite 路径（上述 DirectSsdMerge）。

**持久化/fsync 现状**：fsync 不再发第二次 RPC，`KfsCoroutineCore::sync` 只做 sfence；逐写等待发生在 write_unlocked 内联。**可复用的批量化机制**：
- `JournalService::poll_once` 已有 MPSC inbox + 最多 64 事务的 group-commit（`orchfs_log_transaction_commit_group`），但当前每个写仍等待自己的 commit。
- `WriteCoordinator` 全局 write fence + `spdk_nvme_ns_cmd_flush`（flush 模式下一次 flush 覆盖 fence 前所有写）——现成的 deferred-flush 原语。
- 稳定覆盖写（不改映射/大小）已完全跳过 journal 事务；空事务已被消除。
- 设备层相邻请求合并至 256 KiB（`append_merged_request`）。

**journal 小写成本**：落 NVM 尾部的小 append 仍产生一次带 frame 的 journal commit（STRATA/allocation 元数据 + inode change + RECORD_PMEM），这是 LevelDB append 慢的组成部分。

**migration 缺 flush**（`KfsCoroutineCore::migrate`）：迁移只等 `device_.write` 完成就 commit 映射事务，即使 durability 策略为 flush 也不调 `device_.flush()`；而 foreground 写会调。修复点明确。

### 客户端 IPC 路径（已完成）

**两条阻塞路径**：定位读写（pwrite/pread）走 direct blocking lane——调用线程自己选 thread-local lane、忙轮询 CQ，不经过 client worker 也不用 futex；隐式偏移 write/read 走 `Runtime::block_on` + root 协程 + client worker，多付协程帧、MPSC 入队、`RangeArbiter` offset_gate 和一次 futex 唤醒。

**复制情况已接近最优**：写路径仅一次用户缓冲→SHM slot 复制（`try_submit_scattered` 头+数据一次写入）；服务端零复制（span 直指 SQ slot）；SHM 区域已注册 SPDK DMA，对齐数据可从 SQ slot 直接 DMA 到 NVMe；读路径 KFS 直接写 CQ payload，客户端一次 SHM→用户复制。

**4 KiB pwrite 的固定成本清单**（direct 路径）：
1. adapter 两道 spin gate（进程级 lifecycle_owner + per-fd owner）+ inflight 原子计数
2. lane transport_gate 忙旋
3. 头+数据 memcpy 进 SQ slot
4. **每次提交一次 submission eventfd write() syscall——但 KFS lane poller 永远忙轮询，从不等待该 eventfd，纯浪费**
5. 跨核传输 #1（SQ ring + 数据区 cache line）
6. **KFS 内 lane-owner → inode-owner 的 `schedule_on` 跨 worker 跳转**（server dispatch 时 inode owner ≠ lane owner）
7. CQ publish + **一次 completion eventfd write() syscall——客户端同样忙轮询 CQ，不等 eventfd**
8. 跨核传输 #2 + 客户端一次 eventfd read() drain syscall

**缺失/现成机制**：
- descriptor 内联小数据：不存在（88 B descriptor 只有标量，payload 一律走独立 data slot）
- descriptor 批处理：未实施（posix.md 明确列为未建）
- doorbell suppression：不存在，eventfd 信号每请求两次纯开销；eventfd 基建已就绪，是现成挂点
- hybrid epoll/futex 混合轮询原型曾被否决（QD64 回退 ~21%）
- `Runtime::notify(worker)` 目前是 wake_all，per-worker wake epoch 是文档中已列的改进项
- posix.md 已列 future work："open 返回 preferred lane 以消除 lane worker → inode owner → lane worker 往返"
- 对象池已有：per-lane pmr Pending 池、Runtime 协程帧池
- 尺寸：adapter 默认 4 lanes × ring 64 × slot 1 MiB → SHM ≈ 512 MiB（4 KiB 写只用 1 MiB slot 的 ~4 KiB）

**热点百分比**（posix.md，无 µs 级分解）：优化后剩余热点为 completion-ring acquire、client-worker loop、poll-lane；峰值 inflight 实测 64。

### namespace/listdir 与运行时（已完成）

**listdir 路径**（`Async/server.cpp` 的 `do_read_directory` → `Async/kfs_coroutine_core.cpp` 的 `read_directory`）：
- 目录体是定长 dirent 数组，删除留 `type==0` 墓碑，扫描成本是 O(目录字节数) 而非 O(存活项)。
- 串行化点：(1) server 和 core 都把操作 pin 到 `owner_for(inode)` 单一 worker——同一目录的所有 listdir 批次都在一个核上执行；(2) 每 handle 的 `offset_gate` 写锁串行化 cursor 推进；(3) 每批都通过 `read_unlocked` 全量重读目录体，NamespaceCoordinator 的 dentry cache 只加速 name lookup（`find_child_locked`），完全不服务枚举；(4) 每批新分配 window vector + 每 entry 新分配 string；(5) `open_directory`/`close_directory` 绕经 worker 0。
- 微基准中每线程列自己的目录，扩展性取决于 `owner_for` 哈希把不同 inode 分散到不同 worker。

**NamespaceCoordinator**（`Async/namespace_coordinator.cpp`）：256 分片 × 5 张独立分片表（data_ranges/inode_state_ranges/dentries/snapshots/inode_states），全局 `topology_gate_` 只用于拓扑变更。已有 tracing：`NAMESPACE_WAIT`/`DIRENT_SCAN`/`SNAPSHOT_MAP_COPY` 等 trace 事件与 active/peak 计数。

**Runtime worker loop**（`Async/runtime.cpp` 的 `worker_loop`）：每 tick 依次 poll_services → 发布 `quiescence->poll_epoch` 递增计数（**现成的 watchdog 采样点**：不再前进即 worker 卡死）→ `pop_local` + `coroutine.resume()`（唯一 stall 点，无任何计时/监控包裹）→ spin/futex park。shutdown 的 drain 谓词依赖 `scheduled_items==0`，卡在 resume 里的 worker 永不递减该计数，即 shutdown 挂死的机制。已有 `poller_stats()`、`pending_roots`/`scheduled_items` 等计数器可复用。

**配置**：worker/CPU pin（`RuntimeOptions.cpu_set`、`ORCHFS_KFS_WORKERS`/`ORCHFS_KFS_CPU_LIST`、client 侧 `ORCHFS_CLIENT_*`）；IPC 默认 lane_count 1、ring 256、slot 64 KiB（server 端 ServerOptions 默认 slot 1 MiB）；SPDK 相关 `ORCHFS_SPDK_*`；统一模板 `config/config-template.sh`。

**验证工具**：`scripts/reproduction/orchfs_metadata_bench.c` + `run_metadata.py`（open/stat/listdir/mkdir，默认 1,16 线程）；`run_reproduction.py` 的 Runner 管 KFS 启停与 CPU 分配；`run_filebench.py`、`run_leveldb_ycsb.py`；trace 汇总 `summarize_trace.py`；对照结果在 `benchmark-results/metadata-*`。

## 方案

### 总体策略

七个问题拆成 **9 个低耦合子任务**，分五组：durability（D 组）、写放置（W 组）、小 I/O 路径（S 组）、listdir（L 组）、稳健性（R 组）。核心原则：

- **只做已测浪费的消除，不做投机重构**——已被否决的 hybrid epoll/futex（QD64 回退 21%）与 per-round 批处理（+0.46% 后回滚）不再提。
- 每个子任务独立可实现 / 可验证 / 可回滚，尽量复用已有原语（JournalService group-commit、WriteCoordinator flush fence、STRATA/NVM overlay、DirectoryIndex.complete、worker poll_epoch）。
- 方案依赖的关键源码事实（已验证）：
  - `LogTransaction::invoke()` 当场修改 PMEM 常驻索引，`commit()` 仅持久化 redo 日志保证崩溃原子性。因此 **read-after-write 可见性在 invoke() 后即成立，不依赖 commit()**——durability 可延迟的根据。
  - 读路径对 SSD/STRATA 块一律从设备读（无写回缓存），故 **SSD 写完成不可跳过**；可延迟的只有 device flush 与 journal commit。
  - `orchfs_core_write_pmem` 用非临时存储，之后必须 sfence 才对后续读可见，故 **sfence 属可见性、不可延迟**。
  - IPC 两侧忙轮询从不 read eventfd，每请求两次 `signal_event` write() 纯浪费。
  - `runtime.cpp` 的 `schedule_internal`/`notify` 已是 per-worker 定向唤醒；残留 `wake_all` 只在 root 提交/完成/关闭路径（`block_on` 隐式偏移路径），direct blocking lane 不经过。
  - server dispatch 在 lane-owner worker 上跑再 `schedule_on(owner_for(inode))`；adapter 默认 4 lane vs KFS 16 worker，多数 inode owner 无对应 lane，跨 worker 跳转频繁。

### 子任务列表

#### D1 — 可配置持久化语义（默认 POSIX）：write 去同步化 + fsync 承担持久化 【收益：高】

**目标**：默认模式下 write() 返回即可见但不保证持久，持久化推迟到 fsync；提供开关恢复逐写持久化。直接命中 LevelDB append（0.125–0.596x）与小写固定成本。

**方案**：
- 引入核心级策略 `DurabilityMode ∈ {posix(默认), strict}`，由 `KfsCoroutineCore::create` 接收，`async_server_bridge.cpp` 解析环境变量 `ORCHFS_KFS_DURABILITY`（值 `posix`/`strict`）。与设备 flush 策略 `ORCHFS_SPDK_WRITE_DURABILITY` 正交组合。
- **strict 模式** = 现状：`write_unlocked` 全等待（SSD 写 + 可选 flush + sfence + journal commit）。
- **posix 模式** 改写 `write_unlocked` 尾部：
  1. 仍等待（可见性所需）：SSD 写完成、PMEM 非临时存储 + `orchfs_core_persist_pmem()`（sfence）、`transaction->invoke()` 索引更新、extent 缓存更新（`publish_extent_update`/`erase_extents` 从 commit 之后**提前**到此处执行）。
  2. 不等待：per-write `device_.flush()`；journal commit——已 `release()` 的 transaction 挂入 inode-owner worker 本地的 pending-commit 链表（该 inode 所有写都 pin 在其 owner worker，链表无需跨核同步），write() 立即返回。
  3. 安全阀：pending 计数/字节超阈值时触发一次隐式 checkpoint（等价于对该 owner 执行 fsync 的 flush+drain），避免无界增长。
- **fsync（`KfsCoroutineCore::sync`）posix 模式重定义**：(a) `AsyncBlockDevice::flush()` 经 WriteCoordinator fence 发一次覆盖此前所有 SSD 写的 flush；(b) sfence；(c) 对本 owner 的 pending-commit 链表 group-commit 并等待完成。顺序严格 **flush → commit**（数据先 durable 再提交元数据，data=ordered）。strict 模式 fsync 维持现状（仅 sfence）。
- **崩溃语义（写入文档）**：posix 下 fsync 前崩溃 → 未提交事务由 journal 恢复回滚，未同步写整体消失（不 torn），元数据一致；fsync 后崩溃 → 全 durable。flush 永远排在 commit 前，绝不出现"元数据指向未 flush 的 SSD 块"。

**涉及代码**：`Async/kfs_coroutine_core.cpp`（`write_unlocked` 尾段、`KfsCoroutineCore::sync`、`JournalService` 暴露批量 drain 入口、Impl 增 per-worker pending 链表）、`include/orchfs/async/kfs_coroutine_core.hpp`（`create` 增参）、`KernelFS/async_server_bridge.cpp`（环境变量）、`config/config-template.sh`（新增 `ORCHFS_KFS_DURABILITY`）。

**风险**：日志层能否容纳多笔"已 invoke 未 commit"的并发开启事务——若不可行，退化为 fire-and-forget commit（write 提交进 group-commit 管道但不等待，fsync 只等 journal drain fence + device flush；代价是 SSD 落点未 fsync 写崩溃后为 data=writeback 语义，需文档声明）。pending 链表须在 close/shutdown/migration 前强制 drain。

**验证**：`run_leveldb_ycsb.py` append/load 吞吐 vs sync-fair（由 0.125–0.596x 显著回升）；`summarize_trace.py` 中 journal 等待从 per-write 集中到 fsync；`run_filebench.py` 无正确性回归；崩溃冒烟（fsync 前 kill → 恢复一致、未同步写丢失；fsync 后 kill → 数据在）；strict 模式跑同一矩阵确认等同现状。

#### W1 — 大写/非对齐写边界块改走 STRATA/NVM overlay，替换 DirectSsdMerge 【收益：高】

**目标**：同修 #2（64 KiB 非对齐 0.405x）与 #3（多线程大写 3.3–3.8 vs 4.6–5.5 GiB/s）。二者同源：`direct_ssd_partial_overwrite` 让 >32 KiB 大写的头尾部分块走 DirectSsdMerge（读整块→合并→写回，数据过早进 SSD），而旧同步版总把部分覆盖 SSD 块提升 STRATA、先落 NVM。

**方案**：在 `write_unlocked` 块分类阶段去掉 `direct_ssd_partial_overwrite` 特例分支，让 >32 KiB 请求的部分覆盖 SSD 边界块与 ≤32 KiB 小部分覆盖走同一条路径——`orchfs_core_ensure_strata` 提升为 STRATA，边界字节写入 NVM overlay 页 + segment 描述符（复用"累计 ≥6 满页才下刷 SSD、segment 表满才 MergePage RMW"机制）。边界读彻底消除；对齐主体仍直接 SSD 写；读路径已能 overlay STRATA 块，无需改读。保持 `stable_overwrite` 快路径对全对齐覆盖写不变（已最优、跳 journal）。

**涉及代码**：`Async/kfs_coroutine_core.cpp`（`write_unlocked` 的 `direct_ssd_partial_overwrite` 判定、`DirectSsdMerge` 分支及 `merge_reads` 装配，`direct_ssd_merges` 容器可能整段移除）。

**风险**：STRATA 提升产生 allocation + inode change + RECORD_PMEM 的 journal 成本——与 D1 叠加后该 commit 在 posix 模式被延迟，净负担小；strict 模式下需用矩阵确认大写吞吐不因 STRATA 元数据回退。超大非对齐写下 segment 表下刷频率需观察（可能提早 MergePage RMW，但仍优于每块整读整写）。

**验证**：`run_reproduction.py` 64 KiB 非对齐单/多线程（由 ~0.405x 回升）与大块多线程写带宽（向 4.6–5.5 GiB/s 收敛）；`summarize_trace.py` 确认边界读消失、overlay 路径承接。

#### D-mig — migration 提交前补显式 device flush（#7）【收益：正确性】

**目标**：migration 只等 `device_.write` 完成即 commit 映射事务；崩溃后映射可能指向未 flush 的 SSD 块。

**方案**：`KfsCoroutineCore::migrate` 中设备写成功后、journal commit 之前，当 `device_.write_durability() == flush` 时 `co_await device_.flush()`（与 `write_unlocked` 同款判定）。migration 为后台操作、无用户 fsync 可依赖，此 flush **两种 durability 模式下都执行**（不随 D1 延迟）。

**涉及代码**：`Async/kfs_coroutine_core.cpp`（`KfsCoroutineCore::migrate` 设备写与事务提交之间）。

**风险**：极低；仅 flush 策略下多一次 flush，migration 非前台热点。

**验证**：`run_reproduction.py` 含迁移的 churn 负载无带宽回退；崩溃冒烟（迁移后 kill → 恢复读到迁移后数据、无 garbage）。可独立提交。

#### S1 — doorbell suppression：消除每请求两次 eventfd syscall 【收益：中】

**目标**：direct blocking lane 下 client 每提交 + server 每完成各一次 `signal_event` write() 纯浪费（两侧忙轮询从不 read）。

**方案**：每 lane 每方向加一个共享原子 waiter 标志。消费侧仅在即将 park 前置位、恢复忙轮询时清零；`signal_event` 仅当对端 waiter 置位时才 write eventfd。忙轮询稳态下标志恒 0 → 零 syscall。用"置位后再检查队列"的双检模式防 lost-wakeup。

**涉及代码**：`Async/ipc_transport.cpp`（`try_submit` 的 submission signal、server 完成的 completion signal、poll 侧设/清标志）、`include/orchfs/async/ipc_transport.hpp`（每 lane 原子标志）。

**风险**：低；direct blocking lane 从不 park，标志恒 0，最安全。

**验证**：`run_reproduction.py` 4 KiB 单线程写/读延迟（RTT 下降、比值由 0.394x 回升）；`strace -c -f` 短跑确认稳态每请求 eventfd write 计数趋零。

#### S2 — open 返回 preferred lane，消除 lane-owner→inode-owner 跳转 【收益：中，工程量较大】

**目标**：消除 server dispatch 的 `schedule_on(owner_for(inode))` 跨 worker 跳转（文档已列的 future work）。

**方案**：open/open_at 响应携带该 inode 的 preferred lane——server 侧选一条满足 `lane % worker_count == owner_for(inode)` 的 lane 返回；client adapter 将该 fd 后续请求路由到该 lane，使 lane owner == inode owner。

**涉及代码**：`Async/server.cpp`（dispatch owner 计算、open 响应装配）、`Async/client.cpp`（per-fd lane 路由）、`include/orchfs/async/rpc_protocol.hpp`（open 响应增字段）。

**风险/前置**：默认 4 lane vs 16 worker 时部分 inode owner 无对应 lane，跳转不可完全消除——需先定 lane/worker 配置对齐策略（lane_count 对齐 worker_count，或 inode owner 约束到 lane-owner 子集）。不得为消除跳转解除 inode 与 owner 的 pin（非临时存储依赖 owner 一致性）。故排在 S1/S3 之后。

**验证**：`run_reproduction.py` 4 KiB 与隐式偏移写延迟（跳转比例下降、延迟改善）；`ORCHFS_CLIENT_LANES == ORCHFS_KFS_WORKERS` 配置对照。

#### S3 — root 提交/完成路径定向唤醒替换残留 wake_all 【收益：低】

**目标**：残留 `wake_all` 仅在 root 提交/完成/关闭（`block_on` 隐式偏移路径），改为定向唤醒。

**方案**：root 提交与完成回调把 `wake_all()` 换成定向 `wake_worker(target)`（关闭/shutdown 广播保留）；并评估 `schedule_internal` 本地入队且目标即当前 worker 时跳过自唤醒 futex_wake。仅在能证明目标 worker 会在其 wake_epoch 上观察到时才定向。

**涉及代码**：`Async/runtime.cpp`（root 提交/完成路径、`schedule_internal` 末尾）。

**验证**：`run_reproduction.py` 隐式偏移路径延迟略降；`run_metadata.py` 高线程与 QD64 大块吞吐无回退（防重蹈被否决原型）。

#### L1 — listdir 枚举缓存：complete 目录从 DirectoryIndex 直接枚举 【收益：高】

**目标**：消除每批 O(目录字节) 全量重扫（含墓碑、设备读、per-batch/per-entry 堆分配）。DentryMap 目前仅服务 lookup。

**方案**：
- `DirectoryIndex`（已有 `complete` 标志与 name→Dentry{inode,offset,type}）增设惰性构建、按 offset 排序的枚举快照，在任一 dentry 变更时随 `cache_dentry`/`erase_dentry` 集中失效。
- `KfsCoroutineCore::read_directory`：`directory_complete(inode)` 为真时，游标在枚举快照上 lower_bound 定位直接填充这一批，零设备读、零墓碑扫描，`next_cursor` 契约不变。不 complete 时走现状扫描，但顺带 populate dentry 缓存并在扫全后 `mark_directory_complete`——重复列举从第二遍起命中缓存。
- 命中路径直接把 Dentry.name 拷进 wire，省 per-entry string 分配。

**涉及代码**：`include/orchfs/async/detail/namespace_coordinator.hpp` + `Async/namespace_coordinator.cpp`（DirectoryIndex 枚举快照 + 失效 + 访问接口）、`Async/kfs_coroutine_core.cpp`（`read_directory` 分流、扫描时 populate + mark complete）。

**风险**：任何改目录的路径都要失效快照（`cache_dentry`/`erase_dentry` 是唯一入口，集中失效即可）；offset 语义须与设备体一致；大目录快照内存占用。

**验证**：`run_metadata.py` listdir（ops_per_s 升、p99_us 降、items/op 不变）；`summarize_trace.py` 中 `DIRENT_SCAN` 在重复列举下趋零；对照 `benchmark-results/metadata-listdir-index-*`。

#### L2 — 缓存命中的 readdir 解除单 owner pin，跨 worker 并发 【收益：高，依赖 L1】

**目标**：server 与 core 都把 listdir pin 到单 owner worker，16 线程无扩展。缓存命中枚举是纯内存只读，无需 pin。

**方案**：缓存命中时 `read_directory` 不调 `schedule_inode_owner`、在调用者 worker 执行，仅持目录 range 的 shared read 锁（挡并发 writer、允许并发 reader）；server 侧 `do_read_directory` 缓存命中分支同样跳过 `schedule_handle_owner` 强制 pin。未命中回退现状。快照用 shared_ptr 快照化保证失效与并发枚举的原子性。可选：缓存分支用轻量原子游标替代 offset_gate 写锁。

**涉及代码**：`Async/kfs_coroutine_core.cpp`（`read_directory` 缓存分支）、`Async/server.cpp`（`do_read_directory` 调度/锁放宽）。

**验证**：`run_metadata.py` listdir 1 vs 16 线程（吞吐近线性、p99 由 10.76 ms 回落）。

#### R1 — 协程运行时 watchdog（poll_epoch 采样）【收益：稳健性】

**目标**：`coroutine.resume()` 是唯一无监控 stall 点；卡住的 worker 永不递减 `scheduled_items`，shutdown drain 静默挂死。

**方案**：新增低开销监控线程，周期采样各 worker 的 `quiescence->poll_epoch` 与全局 `scheduled_items`/`pending_roots`。判据：`scheduled_items > 0` 却连续 N 个间隔无任何 poll_epoch 前进 → 判定卡死，输出诊断（哪个 worker、pending 计数）；shutdown drain 等待期间同样报出卡住的 worker，可配置超时后 abort + dump。全程只读原子、不侵入热循环。阈值经 `ORCHFS_KFS_WATCHDOG_*` 环境变量，默认宽松或关闭。

**涉及代码**：`Async/runtime.cpp`（watchdog 线程 + Runtime 生命周期挂载）、`config/config-template.sh`。

**风险**：park 中 worker 的 poll_epoch 也冻结，判据必须同时满足"有未完成工作"以防误报。

**验证**：故障注入（插入死循环协程）确认 N ms 内报出且 shutdown 不静默挂；正常负载零误报、无吞吐回退。

### 执行顺序与依赖

- **无依赖、可并行**：D1、W1、D-mig、S1、S3、L1、R1、S2。唯一依赖：**L2 依赖 L1**。
- W1 与 D1 无代码依赖，但叠加后收益最大（W1 的 STRATA journal 成本被 D1 的延迟提交吸收）。
- 建议批次（低风险高性价比在前）：
  1. **D-mig + R1 + S1**：小改动、低风险的正确性/稳健性/小 I/O 快赢。
  2. **L1 → L2**：listdir 一组。
  3. **W1**：写放置（#2+#3 一并）。
  4. **D1**：最大工程量、LevelDB 收益最高，放 W1 后。
  5. **S3 → S2**：小 I/O 收尾；S2 需先定 lane/worker 对齐策略。
- 实现按用户规则以子任务分派给 subagent（默认 opus），实现与审查分离，每批完成后跑对应验证再进下一批；全部完成后执行 /simplify。

### 整体验证矩阵

| 子任务 | 验证脚本 | 关键指标 | 验收信号 |
|---|---|---|---|
| D1 持久化语义 | `run_leveldb_ycsb.py`、`run_filebench.py`、`summarize_trace.py` | append/load 吞吐比、journal 等待分布 | LevelDB 由 0.125–0.596x 显著回升；commit 等待集中到 fsync；strict 等同现状；崩溃冒烟一致 |
| W1 写放置 | `run_reproduction.py`、`summarize_trace.py` | 64 KiB 非对齐比值、多线程大写 GiB/s | 非对齐由 ~0.405x 回升；大写向 4.6–5.5 收敛；边界读消失 |
| D-mig | `run_reproduction.py` churn + 崩溃冒烟 | 迁移负载带宽、恢复一致性 | 无带宽回退；迁移后崩溃无 garbage |
| S1 doorbell | `run_reproduction.py`、`strace -c` | 4 KiB RTT、eventfd write 计数 | RTT 下降、比值由 0.394x 回升；稳态 eventfd write 趋零 |
| S2 preferred lane | `run_reproduction.py`（lanes==workers） | 4 KiB/隐式偏移延迟 | schedule_on 跳转下降、延迟改善 |
| S3 定向唤醒 | `run_reproduction.py`、`run_metadata.py` | 隐式偏移延迟、QD64 吞吐 | 延迟略降且高并发无回退 |
| L1 枚举缓存 | `run_metadata.py`、`summarize_trace.py` | listdir ops_per_s、p99、DIRENT_SCAN | 吞吐升、p99 降、重复列举 DIRENT_SCAN 趋零 |
| L2 解 pin | `run_metadata.py` 1 vs 16 线程 | listdir 扩展性、p99 | 吞吐随线程近线性；p99 由 10.76 ms 回落 |
| R1 watchdog | 故障注入 + 常规负载 | 检出时延、误报、吞吐 | 及时报出卡住 worker；零误报无回退 |

回归基线统一取 `benchmark-results/`（metadata-*、大写/filebench/leveldb 历史结果）与 sync-fair 对照；trace 类验收用 repro-trace 构建 + `summarize_trace.py`。

### 关键文件

- `Async/kfs_coroutine_core.cpp`（write_unlocked / sync / migrate / read_directory / JournalService；D1、W1、D-mig、L1、L2）
- `Async/namespace_coordinator.cpp` + `include/orchfs/async/detail/namespace_coordinator.hpp`（DirectoryIndex 枚举缓存；L1、L2）
- `Async/ipc_transport.cpp` + `include/orchfs/async/ipc_transport.hpp`（doorbell；S1）
- `Async/runtime.cpp`（wake / watchdog；S3、R1）
- `Async/server.cpp` + `Async/client.cpp` + `include/orchfs/async/rpc_protocol.hpp`（preferred lane；S2）
- `KernelFS/async_server_bridge.cpp` + `config/config-template.sh`（配置注入；D1、R1）
