[English](memory.md) | [简体中文](memory_zh.md)

# Guest 内存与按需恢复

本页定义 RAM 数据路径：外部 memfd 生命周期、missing-page 注册、分层 fault 读取、
推测性填页、释放页的逻辑真值与 checkpoint 变化记录。它说明哪些数据能够按需读取，以及新 Snapshot
捕获哪些字节。[Runtime 恢复流程](runtime_zh.md#restore)负责启动和 VMM 就绪屏障，
[捕获屏障](runtime_zh.md#capture-barrier)负责与设备、磁盘共同冻结。

内存 capacity、Budget、cgroup 执行与 balloon 目标策略见[资源](resources_zh.md)；VMM 补丁契约见
[VMM](vmm_zh.md)；Snapshot 元数据 schema 和发布身份见[制品](artifacts_zh.md#snapshot-format)。

## 按任务选择入口

| 任务 | 从这里开始 |
| --- | --- |
| 恢复正在运行的应用 | [Runtime 恢复流程](runtime_zh.md#restore)；Snapshot S 保存内存和执行状态，其 Sandbox E 依赖描述工作负载和磁盘。 |
| 设置 RAM 容量或活动内存额度 | [资源术语与限制](resources_zh.md#memory-terms)；修改按需加载策略不会改变这些限额。 |
| 在访问前预热最新保存的内存 | [内存预取](#prefetch)，包括范围、配置和日志结果。 |
| 解释内存读取或排查内存相关故障 | [缺页读取路径](#fault-path)和[故障诊断](#memory-diagnostics)。 |
| 判断新快照保存哪些内存 | [Checkpoint 变化](#checkpoint-changes)和[Snapshot 格式](artifacts_zh.md#snapshot-format)。 |

<a id="backing-memory"></a>

## 内存 backing 与所有权

[`memory.Create`](../pkg/memory/memfd.go)以 `MFD_CLOEXEC | MFD_ALLOW_SEALING` 创建 Host 所有的
memfd，truncate 到配置 RAM 大小，seal shrink/grow/继续改 seal，再以 `MAP_SHARED` 映射进 sandboxer。
它应用 `MADV_NOHUGEPAGE`，维持 handler 的 4 KiB 页语义；失败时回滚已完成构造步骤。
继承 fd 使 CH 映射**同一个 inode**；vhost memory-table 接入检查该身份，而不接受无关 backing object。

Host mapping 与 CH mapping 的虚拟地址不同，fault 必须通过注册在 CH mapping 上的 descriptor 解决。
在 Host mapping 上再创建一个 UFFD，不能建立所需的 CH/KVM fault 所有权。
[VMM 补丁 0001](vmm_zh.md#patch-0001)定义 inherited-fd 接入，
[补丁 0003](vmm_zh.md#patch-0003)定义交接及确认。

`Memfd.Close` unmap Host 视图并关闭自身 fd。CH 仍有 fd/mapping 时内核保留 inode，但这不授权提前
释放 Host handler 的缓冲区或借用制品 stream。Runtime teardown 先停止 VMM，取消并 join 服务工作，
再释放其内存和源。地址访问必须在 `Size()` 内；mapping 生命周期与 operation-context cancellation 是不同契约。

冷启动使用 zero source；恢复将当前 S 和有序 parent 打开为 sparse layered memory view。Hole 继承，Zero
遮蔽所有下层，Data 提供字节。Guest release 后只看物理驻留并不足够：handler 的逻辑释放记录阻止旧的
非零 parent 数据重新出现。下文捕获与 fault 规则共同维持这个区别。

<a id="uffd"></a>

## UFFD handler

内存恢复使用一个共享 memfd，由 Host handler 接收 CH 侧的 userfaultfd descriptor。
CH 可以为同一 memory zone 报告多个 region，例如 x86 RAM 跨 PCI hole 分段；这些 fd
共用 handler 的 epoll 集合和地址映射。S 的 self 和 `from_refs` 打开为分层稀疏源：
顶层驻留数据覆盖下层，顶层 Hole 继承父层，Zero 保持为显式零值。

<a id="uffd-registration"></a>

### 内存填充与 backend 映射保护

内存填充只使用 CH 侧的注册。CH 为自己的 memory region 注册 missing-page events；host 通过握手接收 fd，并按共享 memfd address map 验证 region 范围与不重叠。首个 report 启动 handler，后续合法 region 用 `AddUffd` 加入。超界 fault、重复或无效的 region registration，以及截断 source 均会失败并停止继续处理。源码见 [serveandwait.go](../pkg/sandbox/serveandwait.go)、[handler.go](../pkg/uffd/handler.go) 和 [addrmap.go](../pkg/uffd/addrmap.go)。

冷启动和恢复都在向消费者交出内存前，为 sandbox-ctl 的整个 backend 映射注册独立的 `MISSING_SHMEM` + `SIGBUS` UFFD。该守卫没有 reader、异步事件订阅或超时。用户态访问尚未准备的页会触发 SIGBUS；kernel uaccess 或 remote GUP 则可能返回 EFAULT，阻止这类访问提前创建共享零页、使后续 CH COPY 无法安装快照内容。CH 侧成功 COPY 后，backend 别名仍可正常读取共享字节。Vhost 访问 descriptor、ring、data 和 status slice 前仍须调用 `EnsureLoaded`。实现见 [backend_memory_guard_linux.go](../pkg/uffd/backend_memory_guard_linux.go)。

创建守卫、协商特征和注册完整范围都是启动的必要步骤。注册后还会检查新 memfd 是否仍完全为空洞；发现已有 data extent 即拒绝启动，以识别建立保护之前已被创建的页，不改变一般的 CH seed 处理。创建时优先使用 `UFFD_USER_MODE_ONLY`；仅固定创建 flags 返回 EINVAL 时，才尝试 Linux 5.10 支持的 legacy flags。5.10 上 sandbox-ctl 需要已有的普通 UFFD 创建权限；权限、API 或注册错误均作为启动错误返回，不修改主机设置，也不提高内核最低版本。参见 [Linux 5.10](https://github.com/torvalds/linux/blob/v5.10/fs/userfaultfd.c) 与 [5.11](https://github.com/torvalds/linux/blob/v5.11/fs/userfaultfd.c) 的创建路径。所有消费者和 CH handler 退出后，先解除 backend 映射，再关闭守卫。

保护范围是这个 backend VMA，不包括同一 inode 的所有其他别名或 FD 操作。它也不 pin 页面，不能阻止 `EnsureLoaded` 返回后任意并发的 balloon/discard；guest 仍须正常持有在途描述符所引用的页面。Snapshot payload 继续通过 memfd FD 读到独立缓冲区。

<a id="fault-path"></a>

### 缺页读取路径

UFFD 采用两阶段填充：先完成一个缺页，再尽力串行填充相邻页（tail）。只有缺页实际
提交为 `Loaded` 后，fault worker 才能提交 tail。每个 handler 最多持有一个 tail
预留；预留忙时，并发缺页只处理自身页面。缺页不等待 tail 预留或 tail 任务完成；
安装操作仍与 tail 共用 `installMu`，可能等待正在执行的 tail ioctl 释放锁。
并发源 I/O、共享缓冲和 Guest 填页始终有界。`ChunkRun` 为复用一次物理解码结果，
在紧急页复制前完成下述缓冲读取。

填充上限由最终可见的 Run 类型决定：

| Run 类型 | 缺页阶段 | Tail 阶段 | 单次缺页总上限 |
| --- | --- | --- | ---: |
| `Hole`、`Zero`、`Released` | 一页补零，通常使用 `UFFDIO_ZEROPAGE` | 最多 15 页 | 16 页 / 64 KiB |
| 普通 `Data` | 读取并 `UFFDIO_COPY` 一页 | 延后读取和填充最多 15 页 | 16 页 / 64 KiB |
| Manifest `ChunkRun` | 一次读取包含缺页的最终可见 chunk 窗口，先单独填充缺页 | 先填充后缀，成功后再填充前缀 | 一个当前可见窗口，最多 1 MiB / 256 页 |
| 被回收的 `Loaded` | 仅恢复当前页 | 无 | 一页 |

普通 `Data` 的相邻页读取期间，前台缺页可能抢先填入开头几页。读取返回后，后台线程
跳过缓冲区开头连续的 `Loaded` 页，只填充紧接着的一段连续 `Absent` 页。遇到
`Released` 页即停止，不重新读取这批数据。前台缺页仍可独立处理，无需等待后台读取。

`ChunkRun` 表示最终提供内容的叶子是物理 Manifest chunk。Chunk 是解密、解压缩及
启用时内容校验的单位，因此 handler 避免按普通 Data 的固定窗口重复读取它。
`SnapshotReader` 仍只返回从缺页偏移开始的前向范围；`StreamSnapshotSource` 通过
包内可选能力调用 `fetch.ResolveChunkWindow`，根据最终组合 Stream 的元数据，把范围
扩展到同一物理 chunk 内包含缺页的最大连续可见窗口。解析不读取 payload。上层 Hole
透明；上层 Data/Zero、memory section 末端，以及同一底层 chunk 的可见性中断都会
截断窗口。物理 chunk 边界不能绕过 overlay 的遮蔽关系。

Tail 预留在窗口解析和 payload 读取之前取得。预留忙时，只按原前向范围读取并填充
当前 4 KiB 缺页。即使已取得预留，填充候选无效或被截断到仅含缺页时，也会释放预留，
只读取紧急页。其余情况下，handler 将不大于 1 MiB 的窗口同步读入已有缓冲；必需
源读取暂时失败时，重试整个窗口。对完整可见且符合上限的 chunk，这是一次精确的
整 chunk 读取。若 overlay 截断可见性，source 仍在内部完成 chunk 级解密、解压和
配置要求的校验，handler 只接收可安全填充的连续窗口。

Fault worker 从缓冲中取出当前页，执行紧急 `UFFDIO_COPY`。Tail worker 先用一批
填充缺页后的相邻后缀；仅在整批成功后，再用一批填充缺页前的相邻前缀。执行前，从
缺页相邻位置向外重新检查状态，在首个不匹配处截断。任何状态冲突、部分完成或 ioctl
错误都会停止更远范围及后续阶段，且不重试。因此，一个 `ChunkRun` 最多执行一次
紧急 copy 和两次 tail copy。

Worker 启动前，普通 Data handler 分配 64 KiB 共享缓冲；有 chunk-window 能力的
source 使用 1 MiB。冷启动 `ZeroSource` 不分配这两种缓冲。Fault/tail 路径不扩容，
也不创建临时 payload 缓冲；每个 fault worker 另持固定的 4 KiB 紧急缓冲。这约束
handler 自身的新增 payload 分配；source 内部 Run 对象、cache lease 和部分 chunk
解码分配仍由 `SnapshotReader` 负责。

健康路径上，handler 对非零 source 只调用一次 `SnapshotReader.RunAt`；可选窗口
解析器只在 accelerator 内部继续进行元数据 `Stream.RunAt` 调用。普通 Data 和
类零 Run 仍受 64 KiB 状态边界限制。`ChunkRun` 双向候选只含完整页，在一次状态
读锁扫描中按缺页两侧连续 `PageState`、RAM 边界和当前 CH UFFD region 截断。
这些 Guest 填页边界不会缩短已经准入的整 chunk 源读取。

默认 CDC chunk 最大为 1 MiB；Manifest 配置可在解码格式限额内使用更大 chunk，
但 UFFD 缓冲和窗口上限始终为 1 MiB。扩展窗口不可用、无效或超限时保留原安全前向
范围；窗口放不进缓冲时只推进紧急页，不分配更大缓冲，也不增加超大 chunk 专用填页
路径。见 [fault.go](../pkg/uffd/fault.go) 和 accelerator 的
[chunker 配置](https://github.com/kuasar-sandbox/accelerator/blob/main/pkg/manifest/chunker/chunker.go)。

无需补零回退时，每段连续有效 tail 只发出一次多页 `UFFDIO_COPY` 或
`UFFDIO_ZEROPAGE`；`ChunkRun` 的后缀和前缀各自最多一次。内核逐页处理，可能只返回
按页对齐的已完成前缀。Handler 仅将该前缀有条件地提交为 `Loaded`，遇到首个冲突或
错误后放弃剩余 tail，不重试。批量操作保留内核已完成的前缀，并将普通 16 页策略的
常规 tail 降为一次 ioctl；完整可见 256 页窗口的 255 页 tail 最多两次 ioctl。

补零有兼容回退：`UFFDIO_ZEROPAGE` 零进度返回 `EINVAL` 或 `EOPNOTSUPP` 时，
handler 从固定的包级全零缓冲执行 `UFFDIO_COPY`。这会增加一次 ioctl 尝试，
不会扩大填充窗口或增加逐缺页的 payload 分配；补零的 16 页上限不变。
见 [dirty.go](../pkg/uffd/dirty.go)。

`EVENT_REMOVE` 使已丢弃范围重新变为 missing；tail 的条件状态更新不能覆盖并发
产生的 `Released`。`Handler.Close` 拒绝新接入、取消工作、显式停止 event reader，
等待 worker/caller 退出后再关闭接收的 UFFD 和 epoll fd。仅取消 context 不完成
这些清理。Handler 借用 source，不自行关闭它：Runtime 先停止 VMM、排空 backend
和 handler，再释放 memfd；restore 先取消并等待 prefetch 退出，再由所有者关闭
snapshot 和 parent stream。

UFFD 直接重试必需的 `Run.ReadAt`。紧急页及包含它的 chunk 窗口属于必需读取；
纯推测性 tail 只尽力尝试一次。`ChunkRun` 能力、缓冲、tail 预留和 ioctl 部分进展、
EEXIST/EAGAIN 收敛规则继续适用。Vhost 的所有 GPA/UVA 访问先通过所属 CH UFFD
等待确认填充；准备内存失败时，在发布 used-ring 完成记录前终止请求。

CPU 紧急页、backend 必需页和推测性 tail 的安装，与内核 REMOVE/UNMAP 事件读取及
状态发布共用同一 gate。延迟读取的源数据须在 gate 内重新校验；已观察到释放时，
丢弃历史字节且不安排过期 tail。UNMAP 还会唤醒原 UFFD 范围上的等待者，使内核
GUP/KVM 缺页请求重新检查已移除的 VMA 并退出；它不安装替代字节，也不在 runner
停止前 detach 资源。注册、取消、所有权限制及真实共享 memfd/O_DIRECT 回归见
[VMM 集成](vmm_zh.md#patch-0003)。

共享[源读取恢复策略](runtime_zh.md#read-recovery)保留操作 context 和首个终态原因。

<a id="prefetch"></a>

## 内存预取

默认 `off` 按需恢复。最新保存层能代表有效工作集，且预热 I/O 符合部署预算时，
可启用预取。将以下片段保存为 `memory-prefetch.yaml`：

```yaml
restore:
  prefetch: memory
```

将它合并到已有的目标 Host 配置之后，再用合并结果恢复快照：

```bash
sandbox-ctl config --config restore-host.yaml:memory-prefetch.yaml \
  --mode restore --check strict -o restore-prefetch.yaml
sandbox-ctl run --restore /absolute/path/to/state.snapshot \
  --config restore-prefetch.yaml --sandbox-id restored-1 --tty=false
```

配套 runtime 和 Host 绑定按[恢复流程](runtime_zh.md#restore)准备。源码中另有带说明的
[预取策略示例](../examples/restore-prefetch-memory.yaml)。

`restore.prefetch: memory` 是 Host 策略，只预热当前 S self 的文件页缓存或 Manifest
chunk，不包含父内存层和磁盘 stream。传给预取的是已打开的根 stream，因此范围可能
包含 S 的有界 ZIP 元数据尾部，并非仅 memory payload。它不改变稀疏内容、缺页顺序、
C0、S 或 memory parents。配置值非法时在副作用发生前验证失败；来源不支持预取或
预取 I/O 失败时记录日志，恢复继续按需读取。异步任务在 stream 关闭前取消并等待退出。
实现见 [prefetch.go](../pkg/restore/prefetch.go) 和 [restore.go](../pkg/restore/restore.go)。

`memory prefetch` 日志前缀独立报告异步任务结果，不代表恢复就绪状态：

| 日志结果 | 含义 |
| --- | --- |
| `started` | 已开始预热，VM 仍可按需缺页。 |
| `advised` 且 `backend=file` | 已提交文件预热建议，不保证每页已经驻留。 |
| `completed` 且 `backend=manifest` | 选定根 stream 的预取完成；父内存层和磁盘仍不在预取范围内。 |
| `skipped reason=no_capability` | 来源没有预取实现，继续按需恢复。 |
| `failed ... restore_continues=on_demand` 或 `canceled` | 预热未完成；必需运行时读取继续遵守自身的恢复和取消策略。 |

<a id="memory-diagnostics"></a>

## 排查内存与恢复行为

| 现象 | 检查项及解释 |
| --- | --- |
| 启动在创建或注册 userfaultfd 时失败 | 检查首个 Host 错误、内核能力及进程的 UFFD 权限，并使用配套的 patched VMM。[Backend guard](#uffd-registration) 是启动必要条件，不支持通过关闭它恢复运行。 |
| 恢复已就绪，后续工作仍等待内存 | 按需恢复可能在首次访问时读取未触及的父层数据。检查源可用性和[必需读取恢复策略](runtime_zh.md#read-recovery)；S 预取成功不代表父层或所有磁盘已预热。 |
| 预取失败，但恢复成功 | 预热是尽力执行的优化。用上表日志区分跳过/失败的预热和必需源读取失败。 |
| Guest 内存用量与 Host RSS 或配置 RAM 不一致 | 对照[资源定义](resources_zh.md#memory-terms)和[内存用量公式](resources_zh.md#memory-observations)。Capacity、Budget、物理驻留和采样 Guest 占用是不同口径。 |
| 快照大小与配置 RAM 或上次快照不同 | 捕获使用稀疏内容、显式 Zero、dirty 记录和可合并历史。比较[捕获模式](#checkpoint-changes)及包含父层的可达制品图，不能只看新 S 文件大小。 |

<a id="checkpoint-changes"></a>

## Checkpoint 内存变化、释放页与历史合并

当前内存层必须保留尚未再次缺页的释放内容。CH/设备 pause、backend quiesce 后，
捕获在安装锁下联合采样 memfd Hole 与现有 UFFD 页状态：驻留 Data 优先，
Hole+Absent 继承父层，Hole+Released 或 Loaded 表示显式 Zero。Loaded 情况覆盖
补零后又被 CH 最终打洞的页。这是捕获的逻辑状态；驻留 Data 是否实际输出，还取决于
下述捕获模式及 dirty 选择。释放锁后流式读取固定布局；捕获成功或失败都不消费、
重置 handler 状态。Zero 在本地合并、tarstream、Bundle/ingest、发布和恢复中保持
不透明。不需要全 RAM 物化、新 ZIP 条目或累计 dirty 日志。见[捕获布局实现](../pkg/uffd/capture_layout.go)。

新命名内存 checkpoint 固定归并可合并历史，忽略 merge_ref=false。checkpoint 模式
按最终容量校验 32 GiB 上限（含等号）。异步可读性、版本化历史、归属与回收见
[整机检查点 Holder](checkpoint-holder_zh.md)。

普通快照中，CH 具备累计日志时，默认 `merge_ref=true` 捕获相对实例固定运行基线 B 的变化，并吸收
可合并本地历史。`merge_ref=false` 保留完整当前工作集和必要显式 Zero，把可合并本地历史
裁剪成独立 H。带 dirty 元数据的单本地父与多父遵守相同裁剪规则；没有该元数据的
单个 legacy/all-dirty 父可直接复用为 H。没有可合并本地前缀时保留原 memory refs，不新建 H。
捕获成功、失败和模式切换均不清空
CPU/CH/Go/释放累计记录，也不推进 B。没有新 CH API 时，两种模式均保留完整当前工作集；
历史仍利用父层已有元数据裁剪。

可选 `memory.dirty` 的精确编码、存在语义、限额与 reader 兼容由 [Snapshot 工件 schema](artifacts_zh.md#memory-dirty)统一定义。以下机制选择并变换这些标注；恢复继续使用完整 Memory。

历史对有效 dirty 候选取并集，最终值从原始完整 newest-first 层叠 Memory 获取。
只有层声明的有序父视图与实际后缀等价时才使用 clean 标注，否则保留该层全部显式内容。
当前 Data 和 Zero 覆盖历史，Hole 继承。执行状态和 sandbox_ref 只取最新 S。
仅物理引用变更时原样保留位图；内存改变或无法证明等价的 rebase（含 rewrite --skip-verify）
须重算或全 dirty。内容或元数据改变产生新 S identity。

输出前检查既有 64 MiB ZIP tail、载体 extent 和索引预算。仅新增位图导致超预算时，
新捕获可以全 dirty 三条目退化；普通 publish 必须保留已有元数据。稀疏映射超限时仅在
旧逐制品覆盖范围内保留额外 Data，字节取当前完整真值；必要 Zero 不得变成 Hole。
退化记录原因和额外 Data，仍受原预算约束。尺寸证据须在相同 codec/父链/状态下包含
payload、位图/头/ZIP 开销、顶层/H 及按身份去重的可达本地制品。
两架构统一 MISSING + KVM/CH/Go 日志，允许 x86 只读物化保守多报。Host Linux 5.10
基线保持不变。能力识别和兼容边界见 [CH 0012](vmm_zh.md#patch-0012)。

<a id="related"></a>

## 相关文档

[Runtime：启动、控制、捕获与恢复](runtime_zh.md) | [Sandbox 配置参考](configuration_zh.md) | [Sandbox 与 Snapshot 制品](artifacts_zh.md) | [块存储：设备、可写状态与 Checkpoint](block-storage_zh.md) | [资源控制与 Usage 计量](resources_zh.md) | [Guest ABI：启动、应用与 Host 协议](guest-abi_zh.md) | [VMM 集成与 Cloud Hypervisor 补丁](vmm_zh.md)

[组件入口](../README_zh.md) · [构建与补丁材料](../native-deps/README_zh.md)
