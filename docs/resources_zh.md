[English](resources.md) | [简体中文](resources_zh.md)

# 资源控制与 Usage 计量

本页定义每个 sandbox 的资源执行与累计 Usage：部署模式、Capacity/Allocatable/Demand/Budget、
cgroup 与 balloon 控制、节点资源协议、观测、持久化和 `usage` 命令。Capacity、当前预留和观测到的
Host RSS 是不同的量，比较它们前先阅读[内存术语](#memory-terms)。

字段语法与默认值见[配置](configuration_zh.md)。[Guest ABI](guest-abi_zh.md#usage-observations)
定义 Guest 原始观测，本页定义 Host 算术与生命周期；[Runtime](runtime_zh.md#capture-barrier)
协调资源变更与捕获，[内存](memory_zh.md)定义 RAM 页状态和 fault 处理。

## 按任务选择入口

| 任务 | 从这里开始 |
| --- | --- |
| 设置 VM 规格及工作负载内存余量 | [部署模式](#deployment-modes)、[内存术语](#memory-terms)和[配置字段](configuration_zh.md#field-reference) |
| 排查 CPU 或内存限制 | [Cgroup](#cgroups)、[balloon 控制](#balloon-controller)和[压力感知](#pressure-sensor) |
| 限制逻辑磁盘 I/O 或宿主存储流量 | [Diff-COW 配置](configuration_zh.md#diff-cow-policy)和[Linux 宿主 I/O 控制](disk-qos-linux_zh.md) |
| 启用采集并读取当前或已保存用量 | [Usage 操作流程](#usage-workflow)和[CLI](#usage-cli) |
| 解释缺测或不同的磁盘占用 | [Usage 诊断](#usage-diagnostics)和[文件系统计量](#filesystem-and-rss) |

<a id="deployment-modes"></a>

## 三种部署模式

| Mode | `cgroup_path` | `controller` | Behavior |
|---|---|---|---|
| No cgroup | empty | empty | 不写 cgroup；allocatable CPU 必须等于 capacity CPU，allocatable memory 必须处于 capacity 范围内 |
| Static cgroup | set | empty | 本地设置 CPU/memory limit,可运行 local sensor |
| Dynamic | set | set | 通过 resource protocol admission/lease/Budget，并按配置运行 local sensor |

`resources.capacity` 是 guest-visible VM capacity,进入 Portable config. `resources.allocatable` 是 cold start 的 workload 默认值,也进入 Portable config;其中 `allocatable.cpu` 必须是有限数,且满足 `0 < allocatable.cpu <= capacity.cpu`. Restore 保持 E 中的 capacity 和已捕获的 `deflate_on_oom`,但可以从目标节点显式重新应用 allocatable CPU/memory;该运行时 policy 不改写 E 或 C0. `control`、`overhead`、`watermark_high`、`startup` 和 `diff_cow` 是 node policy,不进入 E.

Export/snapshot 获取 MemoryController mutation barrier,并在 freeze 前 lift/drain 可能与 CH pause 竞争的 `memory.high`. Host ping gate 等待已入场探测完成 guest EOF transport barrier。在 CONNECT 和请求写入完成后，即使未收到 pong，响应流 EOF 也表示排空完成；该探测仍然是健康检查失败，计数器和连续失败致命阈值策略不变。CONNECT EOF、取消、截止时间以及其他协议错误仍令排空失败。之后捕获必须单独取得明确的 quiesce 确认才能暂停 VM。该排空独立受 8 s quiesce budget 约束,即使普通 `timeouts.ping` 关闭强制超时也不会无限阻塞捕获. 到期时 host cancel并join该探测,捕获失败后走完整 recovery. Guest quiesce 还会排空并暂停周期 `mem_report`,防止 S 捕获持有 stream lock、仍等待旧 host vsock 的 reporter. Restore 在 ACK 前切换到新 observation epoch;`--resume`/失败 attach 恢复原 epoch,live attach只重开pause gate且不破坏已入场报告的计数. Recovery 在 VM、MUX、app 和 backend 恢复后释放 host barrier.

<a id="memory-terms"></a>

## Memory terms

```text
CapacityMemory      = CH boot memory zone maximum
AllocatableMemory   = workload settled guest headroom
DemandMemory        = controller observation
Budget              = admitted/locally enforced working allowance
VMM memory.max      = CapacityMemory + host overhead
```

Memory S capture记录 CH config/state 和 memfd sparse content;资源 policy 不写入 `snapshot.cfg`. Restore capacity identity来自 E,host若显式给出必须一致. Allocatable CPU/memory 先取 E 中的值，仅由当前 host 显式给出的对应字段覆盖。`startup`、`overhead`、`watermark_high` 和 resource controller binding 来自当前 host;`deflate_on_oom` 保持与已捕获 VMM state 一致;Snapshot 中的 `BudgetAtSnapshot` 仍是 restore initial Budget 的权威值.

<a id="cpu-and-balloon"></a>

## CPU 与 balloon

Capacity CPU 决定 vCPU topology. Allocatable CPU 在 cgroup 模式映射为 `cpu.weight`；无 cgroup 时必须等于 capacity CPU，不能表达独立的 fractional allocation。 Balloon current state由 CH restore state权威恢复,host不从 S 发明第二个 balloon state.

<a id="cgroups"></a>

## cgroup 与 balloon

VMM cgroup 必须预先存在，并委派所需 controller。目录由 operator/orchestrator 管理，
不归 sandboxer 所有。Setup 固定目录 descriptor，并通过它写限制；CH 通过
`CLONE_INTO_CGROUP` 直接创建在该 cgroup 中。Cleanup 只关闭 descriptor，不删除目录，
也不恢复旧限制。Setup 不具备事务性：后续步骤失败不会撤销之前成功的写入。
所有者在复用失败的 setup 前，应检查并恢复预期限制。写入 `memory.swap.max=0`
属于 best-effort，失败时记录日志，不能保证 swap 已禁用。见 [cgroup.go](../pkg/resctl/cgroup.go)。

<a id="memory-enforcement"></a>

### Memory enforcement

静态和动态 cgroup 模式下，内存快照、在线磁盘导出和 VMM 有序关机会临时将 VMM 的 `memory.high` 提升到 `max`，检查 Cloud Hypervisor 各线程的运行进展，包括设备线程和 API 线程。历史 high 事件不会触发固定等待。即使本组计数为零，线程仍可能在等待上级限流结束。无法确认进展时，为已有的节流睡眠预留最多 2.1 秒。上级持续施加的新限流仍可能延长操作耗时。捕获恢复时会还原先前的水位。

只有受管 runner 通过目录 FD 传入专属 `vmm/` 叶组时，宿主机才会尝试主动唤醒。若发现 CH 线程正在 `mem_cgroup_handle_over_high` 中睡眠，宿主机可请求冻结该组并立即撤销一次，随后重新检查线程进展。runner 需要独占该组的冻结控制权，请勿同时使用其他冻结管理程序。共享组、已有冻结请求或受限的上级会阻止主动唤醒。尝试后仍无法确认解冻时，宿主机会终止该 VMM 并报告操作失败。捕获仍需获得独立的 Guest quiesce 确认。`sandbox-ctl` 始终运行在 VMM 组外。

<a id="cpu-enforcement"></a>

### CPU

`capacity.cpu` 决定 vCPU count. `allocatable.cpu` 必须是有限正数且不大于 `capacity.cpu`;在 cgroup 模式映射到 clamped `cpu.weight`。这是相对 contention policy，不是硬性的 fractional-core quota；VMM 的 `cpu.max` 以 capacity 为基础。Controller 可以在lifecycle内调整grant,但不会改写C0或artifact.

<a id="balloon-controller"></a>

### Balloon

Balloon mutation与snapshot/export通过同一barrier序列化. Freeze window不会与async balloon resize并发. Restore以CH state为真实current,再进入新的observation epoch;不会用host YAML重建已恢复balloon瞬时值.

Sandbox-local `MemoryController` 将一份已接收的 Guest ABI `mem_report` 与 CH `vm.info` 合并。Guest 在 cold-launch barrier 后立即报告，此后默认每 5 秒报告一次；epoch/sequence、重试和 quiesce 协议由 [Guest ABI](guest-abi_zh.md) 定义。`Capacity` 取自 host 权威的 CH memory 配置，不能从 Guest `MemTotal` 反推。CH `config.balloon.size` 是 `AcceptedTarget`，`memory_actual_size` 是 `CurrentBudget`，因此 `BalloonCurrent = Capacity - CurrentBudget`，`TargetBudget = Capacity - AcceptedTarget`。`DesiredTarget` 是独立的本地意图。安全观测 Budget 为 `B = max(TargetBudget, CurrentBudget)`。精确相等只作为 `TargetReached` 诊断，不是收敛或结算门槛。`vm.resize` 成功仅表示 target 已接受，不证明 current 进展。

本地计算为：

```text
DemandMemory = max(CurrentBudget - MemAvailable, 0)
RawRequested = min(Capacity, saturating_add(DemandMemory, AllocatableMemory))
DesiredTarget = align_down(Capacity - RawRequested, 64 MiB)
RequestedBudget = Capacity - DesiredTarget
```

Guest 诊断字段与 host `memory.current` 不进入上述 demand 公式。Host `memory.current` 为 `memory.high` 提供安全下界；pressure sensor 也可将其用作下文所述的增长信号。

增长先预留 Budget，再提高所需 `memory.high` 额度，随后通过 `PUT /api/v1/vm.resize` 降低 balloon target，并以 `vm.info` 确认接受。Node 的 partial grant 必须累积到可表示且不超过 reservation 的 Budget，不能取整产生未预留的内存。通过 lifecycle barrier 后，即使 target/current 尚不稳定，安全增长仍可执行。Reservation、high 或不明确的 resize 失败保留向前增长目标并重试，后续较小报告不会隐式回滚它。

收缩要求 fresh、未被更新报告取代的观测以及已知的 CH target/current。每份报告最多允许一个 64 MiB inflate step，并保留一步 deadband。新 target 必须大于 accepted target，且同时不超过 desired target、capacity、`AcceptedTarget + 64 MiB` 与 `BalloonCurrent + 64 MiB`，计算采用 checked 或 saturating 算术。Resize 前须在 mutation gate 内重新检查 CH 和这些边界；actual 反向变化或 accepted target 改变会使候选失效。Target 操作确认后，`B < Reservation` 时按 B 降低 `memory.high` 并把 B 作为绝对 reservation baseline 提交；`B == Reservation` 不重复提交；`B > Reservation` 时既不返还，也不把 actual 移动当作 node grant，而是交给既有 demand/pressure grow 路径。因而部分观测进展无需 target 相等即可结束本轮，后续报告继续处理进展。更新的已接收报告、不可用的 CH 状态以及 high/reservation 失败都会阻止过早返还。未完成 grow 保留其 reservation；部分提交后的 grow 从最新 baseline 请求差额。Shrink 响应丢失时，无论 node 是否已提交，已发送的较小 baseline 都是保守恢复值。Mutation gate 覆盖 CH 与 `memory.high` 变更，但不覆盖随后的纯 node commit RPC。Guest 应急 deflate 不能绕过这些条件。

短暂分配突发可能触发 Guest 应急 deflate，并在两份报告之间结束。如果随后 inflate 停在 accepted target 以下，controller 可在同一 epoch 内两份新鲜报告确认 target 和 actual 均未变化后，重新通知同一个 target。新鲜报告的 RequestedBudget 必须不超过 TargetBudget，且现有 reservation 仍须覆盖 TargetBudget。正常的有界新 target 和部分结算优先执行。未完成的 grow、restore normalization、pressure、已被取代的报告，以及任何 actual 或 target 变化，都会使重试候选失效。操作仍通过 mutation gate 与 snapshot/export 串行，并在写入前重新检查 CH 状态及报告资格。这次重试不申请额外 reservation，不降低 `memory.high`，也不返还 reservation；后续 actual 观测沿用正常结算路径。每次尝试都会消耗两份报告的确认，因此 reconcile ticker 不会反复 resize 停滞的 Guest。响应丢失后，仅凭 accepted target 未变不能确认该次通知送达，HTTP 成功也不能替代实际进展观测。

源码见 [memory.go](../pkg/resctl/memory.go)、[memory_controller.go](../pkg/resctl/memory_controller.go) 和 [balloon.go](../pkg/resctl/balloon.go)。先通知逻辑释放、再稀疏物理回收的顺序由 [VMM patch 0004](vmm_zh.md#patch-0004) 定义。

<a id="resource-protocol"></a>

## Resource protocol



共享 wire 类型、字段名和帧编码由 [`pkg/resource`](../pkg/resource/proto.go) 实现，
客户端行为见 [`client.go`](../pkg/resource/client.go)。消息为四字节 little-endian 长度加 JSON，
payload 上限 64 KiB；默认 controller socket 为 `/run/sandbox-resource.sock`。
客户端能力包括 admission、settlement、Budget 请求、heartbeat/release、OOM 报告、恢复 state sync
和有界管理视图。

本页定义 sandbox 一侧的观测、变更和生命周期边界。Controller 的 admission 决策、peer authentication、
租约、重连 reconciliation 与节点池计量由
[orchestrator controller 协议](https://github.com/kuasar-sandbox/orchestrator/blob/main/docs/node-resource_zh.md#controller-protocol)定义。
Wire 名保留兼容含义：`floor_memory_bytes` 是稳定期 headroom，`startup_budget_memory` 是冷启动
InitialBudget，`allocatable_at_snapshot` 是恢复 BudgetAtSnapshot，不能把它们都解释为 RSS 观测。
未知的已声明 client feature 为 peer compatibility 而忽略。Portable E/S 不保存这套 Host 所有权协议。

双方协商 `cache_budget_v1` 后，Admit 同时核准 Guest 初始预算和最小
`cache_initial` 缓存预算，并固定本轮 `cache_maximum` 上限。运行中的
`request_cache_budget` 携带安全的绝对 `cache_current`、申请增量
`cache_requested` 和节点回复的 `cache_reservation`。资源池缓存额度与 Guest
内存预算独立：未配置池级 `cache_capacity` 表示不限池级缓存额度，单沙箱
`cache_maximum` 仍然生效。缓存先获得授权再分配物理页，真正归还物理页后
才允许节点转授；Guest Budget、balloon 与 `memory.high` 保持原机制。

Runner 按新准入的 4 KiB 缓存页估算增长速率，在突发写耗尽当前额度前申请扩容。
预测窗口至少为 250 ms，申请阈值可提前到尚有 128 MiB 余量时。单次申请
最多 32 MiB。零增量后按 250 ms 与节点冷却时间中的较大值重试。
已确认的额度按 1 MiB 分步兑现。缓存已满且腾位需要淘汰活跃 Clean 页时，新 Data
写可等待下一个本地扩容步骤完成。两笔额度交接时，写入方最多共同等待一次 2 ms。
超时或被拒后即可照常淘汰，直到新的额度兑现。已过期的槽位仍可立即复用。
每块盘的 `diff_cache_admission_evicted_pages`、
`diff_cache_resize_evicted_pages` 和 `diff_cache_upper_read_miss_pages`
分别统计为新页腾位而淘汰的页数、缩容淘汰的页数和 upper 读未命中的页数。

协调回收完成时，可选字段 `done.evicted_clean_pages` 汇总本任务各步实际移除的 4 KiB
Clean 页，包括物理收缩回滚前已经淘汰的页。仅返还空闲容量时，淘汰页数可为零。
运行时收到 ACK 前保留原值，StateSync 重发沿用同一结果。旧运行时可省略该字段。
该统计只供诊断，不参与授额和结算。

Admit 同时确认 `cache_reclaim_v1` 后，闲置缓存只通过独立的
`cache_reclaim_update` 报告有限主动意图，获得节点许可后才执行物理回收。
节点使用同一个有限后台执行路径协调主动回收与缓存不足时的补充让渡；
当前可调度主动供给优先，已发任务不会因目标清零或超时而自动取消。
资源池可显式配置 `cache_low_watermark`，在缓存已分配量不高于该阈值且
本池没有真实缓存额度缺口时暂缓新增主动许可。省略阈值时不启用该暂缓，
也不继承 Guest 内存水位。

每份任务携带稳定的运行身份、序号、来源和不可变最大字节数。部分归还和
零归还都结束本次有限尝试；完成消息同时上报物理释放后的绝对容量与后续
主动机会（或明确暂无），保留到节点显式回复对应 `cache_reclaim_ack`。
重复响应不会重复执行任务，未决任务或完成消息确认前不继续增长缓存。
零结果仅在观察到有意义的新可退状态后恢复主动供给；必要的低频重新验证
也需取得有限许可，不能只刷新时间或意图序号反复尝试。

`state_sync` 除最新缓存容量外，还携带已接受任务或未确认完成结果。
其中回收状态的 `current` 单独确认已完成物理分配的容量；仅收到增长授额
不代表物理分配已经完成，节点不会据此提前发出新的回收任务。
运行身份编码在既有不可变 lease 的 feature 列表中，不向 lease 增加动态
回收状态。已进入协调模式的运行在重连时必须再次获得能力确认，不能因
节点缺少能力而静默恢复本地自主回收。节点恢复期间保留未知执行权，直到
参与者完成同步或确认退出。旧节点和既有 legacy 运行保留原本地闲置回收及
建议目标行为；完整的节点限速与来源互斥保证，要求参与实例全部支持并
协商新模式。

<a id="resource-states"></a>

### Lifecycle states

| 阶段 | 资源生命周期 |
| --- | --- |
| 冷启动 | 准备策略，准入初始预留，启动 VMM，就绪后结算。 |
| 捕获 | 持有变更屏障完成冻结和捕获，按操作要求继续运行或退役源实例。 |
| 恢复 | 准入捕获时的初始 Budget，恢复并运行 VMM，在新观测 epoch 中结算。 |

Controller lease、heartbeat和recovery inventory只管理host resource ownership,不进入Portable config.

<a id="resource-capture-barrier"></a>

### Capture barrier

Snapshot/export 前，mutation gate 阻止新的 CH balloon 和 `memory.high` 写入，
并等待已入场的写入完成。它不冻结全部 node reservation 通信：动态 grow 可在取得
该 gate 前预留资源，动态 shrink 则在 node-only commit RPC 前释放 gate；静态
settlement 仍在 gate 内。Recovery 在 guest/app 能继续后释放 barrier，使后续本地变更恢复。

<a id="pressure-sensor"></a>

### Pressure sensor

Static/dynamic 模式可用 PSI 或 `memory.events.local` polling，也可用
`resources.control.sensor.mode: none` 禁用。PSI trigger/debounce 来自 Host config，
不写入 E。Sensor 只向本地 controller 提交合并的 pressure signal，在 capture gate
持有期间仍可继续提交；gate 串行化最终的 CH 和 `memory.high` 写入。
`events_poll` 模式下，host charge 上升且超过有限 `memory.high` 的 95% 时，可请求
low-urgency 预测增长；这是 pressure signal，不是用 RSS 替代 Guest demand。
Guest report 的 epoch/admission 由 controller 与 Guest lifecycle 管理，不由 sensor 管理。

<a id="usage-workflow"></a>

## 启用并查询 Usage

采集默认关闭。在下一次冷启动、`run --from` 或 `run --restore` 使用的 Host
配置中加入以下策略：

```yaml
usage:
  enabled: true
  sample_interval: 1s
  flush_interval: 5m
```

冷启动时，将片段保存为 `usage.yaml`，合并到完整的 `sandbox.yaml` 之后。
在原配置使用的同一个工作目录中执行：

```bash
sandbox-ctl config --config sandbox.yaml:usage.yaml --check strict -o sandbox-with-usage.yaml
sandbox-ctl run --config sandbox-with-usage.yaml --sandbox-id s1 --tty=false
```

`run` 持续连接该实例，在第二个终端执行下文查询命令。内存恢复时，把片段
合并到[目标 Host 配置](runtime_zh.md#restore)，它不保存在快照中。
[Usage 配置](configuration_zh.md#usage-policy)定义覆盖规则和周期校验。
`usage` 查询只读取已有状态，不启用采集、不触发新样本，也不强制保存。
Guest 指标在工作负载就绪并完成有效观测后可用。

<a id="usage-cli"></a>

## `sandbox-ctl usage`

`sandbox-ctl` 通过 `pkg/usage` 唯一负责采样调度、CPU 差分、Gauge 积分、
采样峰值、归并和持久化. `usage.Snapshot` 是累计状态, `usage.Record` 是
自包含保存记录. `sandbox-init` 只按请求读取、解析原始观测, 不包含 usage
ticker、累计器、历史摘要或可靠补发队列.

Usage 是可选观测, 不是账单、资源限额或物理成本归属. 范围只有 Guest 总/逐
vCPU 执行时间、Guest 物理内存、受管理可写文件系统占用, 以及 CH/sandbox-ctl
进程 CPU 和独立的 `RssAnon`/`RssFile`. 不包含 UFFD、网络或磁盘操作次数、
字节和时延. 既有诊断遥测和资源控制保持独立. 不提供 daemon、exporter、
计费策略、消费 ACK、全局 WAL 或删除后保留服务.

```bash
# 从运行中的 owner 读取内存状态和已经确认的保存状态。
sandbox-ctl usage --sandbox-id s1

# PathID 定位目录；SandboxID 仍是文件及记录身份。
sandbox-ctl usage --sandbox-id s1 --path-id instance --saved

# 读取已停止实例的数据，不启动 VM 或修改文件。
sandbox-ctl usage --sandbox-id s1 --offline
sandbox-ctl usage --file /var/lib/sandbox/s1/s1.usage

# 分页读取历史；下一页将 next_cursor 传给 --cursor。
sandbox-ctl usage --sandbox-id s1 --history --limit 10 --cursor 0
```

输出是无损 JSON, `--json` 默认 true. `--run-root` 默认 `/run/sandbox`,
`--base-root` 默认 `/var/lib/sandbox`, `--path-id` 默认 SandboxID.
`--timeout` 限制查询, 包括离线 recovery/history, 默认 5 s 且必须为正. ctl socket 不存在或拒绝连接时
允许离线回退, 其他连接/协议错误明确失败. `--file` 隐含 `--offline`, 可以从
去掉 `.usage` 后缀的文件名推导 SandboxID.

`--saved` 省略 `live`. 历史查询采用非负字节 cursor 和 1–100 条记录的 limit,
默认 10. Host usage response 上限 1 MiB, 一页放不下时须减小 limit.
在线和离线读取器每次只解码、编码一条有界记录, 在保留或编码完整请求记录集合前
拒绝超出 JSON 预算的页, 并计入字符串转义膨胀. 历史不返回活动尾部.
普通 ctl 请求的 framing 和大小上限不变.

View 包含 `enabled`, 可选的 `live`/`saved`, `saved_end`, `saving`,
`unknown_tail` 和可选 `save_error`/`read_error`. 在线 `saved` 是 owner 已采用
的基线: 启动时恢复的完整存活记录, 或该 owner 后续已确认完整追加的记录.
在途写入的 CRC 可读不能单独推进基线. 离线 `saved` 是恢复校验通过的最后一条
完整存活记录, 不证明原 writer 已确认追加. 两种视图都不保证宿主崩溃或掉电后
仍存活, 写回边界见 [Usage 持久化与文件格式](#usage-persistence). `live` 包含已经接收但仍在保存或尚未提交的输入,
崩溃后可以回退到存活的 saved. 缺测、未保存输入和文件尾部不确定是不同状态.

Live 状态可在逐项指标归并之间复制, 不是整轮观测的原子发布. 应分别读取
各 Gauge 的 `last_request_id`、状态和位置; 内存可能已反映恢复后的请求,
而文件系统仍描述前一次缺测请求. 查询不等待整轮边界, 也不改变任一指标
已接收的输入.

在线查询只复制已有状态或读取已确认历史, 不触发 Guest/CH 采集、累计推进或
flush. 离线 reader 获取非阻塞共享文件锁, 拒绝与活动 writer 并行读取; 此时应
查询该 writer 的 ctl socket. 关闭 usage 不删除已有文件, 仍可离线读取.

CLI 使用 [pkg/usagereader.Read](../pkg/usagereader/read.go), 这是 CLI 和本机
conductor adapter 的公共读取入口. 调用方沿既有生命周期权威定位当前对象的
control socket 和保存文件路径, 再传入精确 SandboxID、context、snapshot/saved/history
选择、cursor 和 limit. Reader 复用既有 `Recover`、`ReadHistory` 和文件锁;
[MarshalHistory](../pkg/usagereader/history.go) 与在线 owner 共用同一个有界分页编码器.
不增加第二套 codec、恢复算法、累计器或持久状态. Native JSON 保持无损, 不经过
浮点中间值; live、saved 或 history 数据中的 SandboxID 不匹配时拒绝.
ctl response envelope 始终携带 owner 的 `sandbox_id`, 即使 usage 关闭、
live/saved 为空或历史为空, 也必须核对身份. 该字段不改变 native View/Record 或文件格式.
空历史返回 `records: []` 及已校验的 next cursor. 在线分页必须显式返回不回退的
cursor: 非空页推进 cursor, 空页保持 cursor, 记录数不得超过请求 limit.
saved view 必须在且仅在存在 saved record 时携带正数 `saved_end`.
非法 owner response 不允许回退离线读取. 离线 open 使用非阻塞标志,
先拒绝 FIFO 等非 regular file, 不会为等待 FIFO writer 而绕过 timeout.

只有 socket 不存在或拒绝连接时允许回退. 一旦已连接 owner, EOF、非法 response、
owner 错误、取消或超时都使查询失败, 不能被可读的保存文件替代. 取消会关闭当前
ctl connection. Owner response 完成 JSON 解码、验证和 saved view 投影后,
也会检查取消. 离线取消会停止调用方等待, 并在文件读取之间检查取消.
阻塞的文件系统调用继续持有执行槽和共享锁, 直到实际返回; 每进程最多有 8 个
离线执行, 包括调用方已取消的执行. 等待执行槽同样遵守查询 deadline.
这不会使文件系统调用变成可中断操作, 也不改变 native saving.
Telemetry 通过 conductor 消费原生 stats,
不直接调用此 ctl/file reader.

<a id="usage-diagnostics"></a>

## 阅读结果并排查缺测

普通查询返回 View，当前指标位于 `live`，最后保存的记录包含 `saved.snapshot`。
历史查询返回 `records` 和 `next_cursor`。Counter 和 Gauge 是按 `name` 选择的
数组项，不是 `live.guest.memory` 这样的 JSON 对象路径。例如，安装 `jq` 后可执行：

```bash
sandbox-ctl usage --sandbox-id s1 | jq '{
  enabled, saving, unknown_tail, save_error, read_error,
  gauges: ((.live // .saved.snapshot // {}).gauges // [])
}'
```

该命令原样显示数值字符串。消费端计算总量或平均值时，应使用能够表示文档所述
128 位值的整数运算。

| 观测结果 | 含义及下一步 |
| --- | --- |
| 在线查询返回 `enabled: false` | 本轮没有活动 sampler。在下一次运行或恢复的 Host 配置中启用 usage；重复查询不会开始采集。 |
| 有 `live`，没有 `saved` | 尚未采用完整的保存记录。检查 `saving`、`save_error` 和保存周期。 |
| `saving: true` | Writer 操作正在执行。查询不会等待它；稍后再查看，持续不结束时检查存储。 |
| `unknown_tail: true`、`save_error` 或 `read_error` | 保存或恢复尚有未解决错误。保留文件，检查其底层文件系统、容量、权限和 Host 日志，只使用已确认的保存前缀。 |
| `status` 为 `missing`、`timeout`、`busy` 或 `invalid` | 最新尝试没有提供有效观测。`last_value_bytes` 可能仍是最后已知值；检查 `value_known`、`last_value_at_ns` 和覆盖率，不能当作新观测或零值。 |
| `status` 为 `paused` 或 `unsupported` | 来源已离开活动采样域，或不支持该指标；这些区间不增加 Gauge span。 |
| Guest 内存缺测，但文件系统/RSS 持续推进 | 检查工作负载就绪状态、Guest usage 通道和 CH balloon actual 的新鲜度。变更/API 路径忙可能单独使内存缺测；配置的 Budget 不能替代用量观测。 |
| 离线读取提示活动 writer | 查询在线 owner 的 control socket。不要绕过文件锁，也不要把在途文件副本当作已确认保存视图。 |

Counter 的 `complete: false` 保留已知总量，同时标记存在未知区间；Gauge 的
`continuous: false` 阻止跨缺测区间积分。它们都不表示已知用量为零。Live 视图
可能包含不同观测轮次的结果，应逐指标检查状态和请求身份。

<a id="usage-metrics"></a>

## Usage 指标、单位和计算

本节是 CLI、协议和生命周期文档的单位与公式唯一说明来源. 所有 JSON 计数、
大小、时长、位置及 128 位值均为十进制字符串, 不使用浮点数. CPU 总量单位 ns,
占用单位 byte, 面积单位 byte·ns, span/covered 单位 ns. UTC 字段为 Unix ns,
只用于外部关联. 位置是相对 `Snapshot.run_epoch`/`started_utc_ns` 的有符号
单调 ns, 不能跨运行相减.

| Name | Source and meaning |
|---|---|
| `gvisor.cpu` | 独占 cgroup v2 的 `cpu.stat usage_usec` 减去本代基线，转换为纳秒 |
| `gvisor.memory` | 独占 cgroup v2 的 `memory.current` 字节数，包含计入该组的运行时及缓存 |
| `guest.cpu` | CH 进程 `/proc/PID/stat` 的 `guest_time` |
| `guest.vcpu.N` | 已验证 `vcpuN` task 的 `guest_time` |
| `ch.cpu`, `sandbox_ctl.cpu` | 对应进程 `utime + stime` |
| `guest.memory` | Guest 非空闲物理 RAM 减去 live balloon current |
| `filesystem.root`, `filesystem.disk-N` | 一个受管理可写 ext4 文件系统的占用 |
| `ch.rss_anon`, `ch.rss_file` | CH status 的 `RssAnon`、`RssFile`, 分项保存 |
| `sandbox_ctl.rss_anon`, `sandbox_ctl.rss_file` | sandbox-ctl status 的对应分项 |

gVisor 的 `gvisor.*` 和 `sandbox_ctl.*` 分开统计，停止新增 `ch.*`、`guest.cpu`、`guest.vcpu.N`、`guest.memory` 读数，已保存的历史仍可读。缺样和退役时未观测到的 CPU 尾段不能按零折算，计费前需检查状态和完整性。受管 Overlay 按可写层统计逻辑块占用，与快照和物理分配口径分开。

<a id="cpu-counters"></a>

### CPU Counter

`guest_time` 已包含在 `utime` 中, 不重复加到进程 CPU. Host boot identity、
PID/TID 和 starttime 共同标识来源. Parser 先定位 `comm` 终点再读取字段,
正确处理空格和括号. 合法 vCPU 映射缓存并重新验证, 缺失线程不按进程总量摊差.

`/proc/self/auxv` 的 `AT_CLKTCK` 提供 USER_HZ, 不依赖 libc、cgo 或
`getconf` 子进程. Linux amd64/arm64 使用已核验的 little-endian ELF64
auxiliary-vector 布局, 错误、缺失或重复值使 reader 失败. 内核 `CONFIG_HZ`
不是这个换算尺度. 两个二进制继续使用 `CGO_ENABLED=0`.

Counter 保留已知累计 ns、原始 ticks、尺度、换算余数及来源/完整性. 已知创建
来源计入首次轮询前 CPU. 整数换算跨轮询保留余数, 不逐秒舍入后相加. 来源计数
回退不会下溢或悄悄扣除已知用量. 同一原生 Counter 可在漏轮询后恢复差值,
但这不恢复 Gauge coverage. 新来源的已知创建基线不证明旧来源末段已知.
已确认身份的 vCPU 暂时失读时保留已知基线, 后续同身份 Counter 可补齐漏读 ticks.
首次身份未知、确认线程退出/更换、映射歧义或终态读取失败仍标记 incomplete;
重新发现线程不能恢复已经丢失的完整性.
来源丢失的有效性标记按 vCPU 有界保留, 不因结果被拒收而遗忘; 被拒收结果本身
不计入 CPU ticks, 也不改变其时间戳.

CH 的唯一 wait owner 使用 `waitid(WNOWAIT)`, 重试 EINTR, 在 proc 状态仍
存活时尽力最终读取, 然后调用 `cmd.Wait`. 不增加第二回收者, 不改变退出升级
或输出排空. 即使总量可用, 未知逐线程末段仍标记 incomplete. 活动的
sandbox-ctl 无法观察自身最后一次读取之后的退出/保存 CPU, 因而其终态记录保留
已知总量但不声称完整. 新 Host owner 重新打开已有 usage 文件供后续累计时,
保留已知 CPU 累计, 但将 `live` 的跨进程历史标记 incomplete. 已保存或离线读取
的记录保留写入时的完整性标志; 标志描述已记录的前缀, 不证明其后未知尾部完整.
即使最后记录正常封口, 也不能排除其后有一次
消耗 CPU 却未写出任何记录便崩溃的运行. 空文件和部分追加同样无法证明历史
完整. 只有新建文件能确认逻辑历史的已知起点; 本实现不增加同步启动标记或 WAL
来证明各次运行相邻.

<a id="memory-observations"></a>

### Guest 内存和 Balloon

Guest 观测来源见[原始 usage ABI](guest-abi_zh.md#usage-observations)。

```text
G = (PresentPages - BuddyFreePages - PCPFreePages) * PageSize
B = validated CH Capacity - vm.info.memory_actual_size
M = G - B
```

只有 `M` 进入 Gauge 及峰值, `max(G)-max(B)` 不是它的峰值. 缺字段、域不一致、
负值及溢出使观测无效, 不 clamp 成零. CH Capacity 不能代替 Guest present.

确认 no-device 时 `B=0`. 设备存在但 actual 未知、只有 seed 或已过期时, 内存
缺测而不是零. actual 与 target 不同仍可有效, 不等待收敛. Desired/accepted
target、resize 参数及控制器 Budget 都不是 Guest usage.

只有真正成功且通过范围检查的 CH 读取更新 actual 起止时间、序号和 live
instance identity. 目标写入、缓存返回不刷新时间, restored seed 不是新读取.
Sampler 优先复用合格 actual, 否则用已有 client 至多补一次有界只读查询.
mutation/API 锁忙时立即拒绝准入, 不等待或创建替代 worker. 既有控制顺序和
单写者约束不变.

包含 CH 实际读取及 Guest 请求窗口的联合区间必须放进一个 sample interval.
这是跨来源采样近似, 不是原子物理内存真值. 不需要 Guest Balloon proc 字段、
内核补丁、inflate/deflate 事件差值 fallback 或新增 CH statistics ABI.

<a id="filesystem-and-rss"></a>

### 文件系统和 Host RSS

Guest 观测来源见[原始 usage ABI](guest-abi_zh.md#usage-observations)。

```text
filesystem occupancy = (f_blocks - f_bfree) * unit
unit = nonzero f_frsize, otherwise f_bsize
```

不使用 `f_bavail`。恢复后的已有占用完整计入，不扣启动初值。
`filesystem.root` 表示受管理的可写根文件系统；`filesystem.disk-N` 使用 launch
布局中从 0 开始的数据盘序号，它不是 orchestrator 的 Workspace ID。不支持的文件系统
类型或无效的 statfs 单位字段返回 `unsupported`。只读 lower 文件系统不单独计量。

磁盘占用需要区分以下口径：

| 口径 | `sandbox-ctl usage` 是否提供 | 如何理解 |
| --- | --- | --- |
| Guest 受管理可写文件系统占用 | 是，`filesystem.*` Gauge | 上述 `statfs` 公式包含文件系统元数据，不必等于文件大小之和。 |
| 虚拟磁盘仍保留的逻辑块 | 否 | 删除文件后，磁盘数据可能保留至 discard/回收；见[回收机制](block-storage_zh.md#discard-and-reclamation)。 |
| 本地活动 DIFF 存储与缓存脏页 | 否 | 属于 Host 存储/缓存层，见[逻辑状态计量](block-storage_zh.md#logical-state)。 |
| 可达的共享快照/制品存储 | 否 | 不可变制品与共享依赖需要独立的存储计量，见[制品图](artifacts_zh.md#artifact-model)。 |

因此，`filesystem.*` 下降不代表 Host 存储或共享快照已经回收相应字节。
RSS 只读取两个进程的 `status`，将 kB 换算为 byte，不扫描 `smaps`。
这些分项既不是全部非 Guest 内存，也不是独占物理成本。

<a id="usage-sampling"></a>

## Usage 采样与区间摘要

默认每秒观测并立即归并, 内存和磁盘均不保存秒级序列. 专用可复用管理连接承载
`usage_request`/`usage_response`; 原始字段、准入、deadline 余量及 quiesce
规则见 [Guest ABI](guest-abi_zh.md#usage-observations).

每个请求有运行代次内单调 ID. 迟到、重复或旧代次结果丢弃, 重连只读新数据.
代表时间使用实际 Host 请求窗口中点 `start.Add(end.Sub(start)/2)`, 保留
单调语义, 不跨 Host/Guest UTC 相减. 摘要 `max_read_window_ns` 保留合格
窗口的最大宽度, 不保存逐次窗口.

同源、同时间域的两个相邻有效 Gauge 观测, 请求/时间递增且间隔不超过两倍
sample interval 时, 使用左端积分:

```text
dt = right_time - left_time
integral_total += left_value * dt
covered_total  += dt
span_total     += dt
```

失败、明确作废、已知遗漏调度槽、来源变化、时间非递增及长间隔都会断开连续性.
缺测不补零, 不无限延续旧值. span/covered 同域, 缺失时间只进入 span 一次,
不在失败和恢复时重复计算. paused/unsupported 域不增加 span. 首样本只建立
基线和采样峰值, 不产生面积.

面积为检查溢出的无符号 128 位整数. 两个累计端点的平均值为
`area_difference / covered_difference`, 分母为零时不可用. span/covered
单独反映覆盖率. 峰值是采样峰值, 不保证连续时间内真正最大值.

保存不外推到尚未观测的五分钟边界. 最后有效端点跨保存保留, 跨边界区间在右端
样本到来时只封闭一次; 左端值可以参与该新区间峰值, 更早无关历史峰值不延续.
记录窗口包含面积、span/covered、样本数、峰值及位置、最大读窗口, 保存不重置
累计总量.

<a id="usage-persistence"></a>

## Usage 持久化与文件格式

文件唯一位置为 `BaseDir/<SandboxID>.usage`, BaseDir 按既有生命周期从
BaseRoot/PathID 派生. 逻辑身份不是 RunID, 正常重启延续同文件. 新 SandboxID
的克隆具有独立历史. Usage 不进入 E/S, 恢复旧业务快照不会回滚用量文件.

Host 只保留常数个状态:

```text
S = confirmed saved baseline + file offset
F = immutable record currently being saved/reconciled
A = active observations merged while F is in flight
```

Live 累计包含 F/A. `WriteAt` 完整写入且没有错误时, 只把 S 推进到 F.
追加失败或短写后, 只有 truncate-to-S 成功确定逻辑回退, 才能把区间统计并回 A.
截断失败保留 F 原身份及内容, 在下次追加前先处理尾部. CRC 可读不能推翻
当前 writer 的追加失败或未完成状态; 新进程采用完整存活记录是另一种情形.

Usage 不执行显式文件、目录或文件系统同步: 不调用 `fsync`、`fdatasync`、
`syncfs`、`sync`, 不强制范围写回, 不使用同步打开标志. 此规则覆盖创建、
周期保存、回退、恢复和正常退出. 写回由操作系统及底层存储决定.
`saved` 仅表示逻辑追加完成, 不表示稳定存储持久化. 宿主崩溃或掉电可能丢失
已经确认的记录甚至整个文件, 也可能留下损坏; 恢复只能使用实际存活的有效字节.

每个 frame 的 16-byte header 依次为 `KUUSAGE1`, little-endian uint16
format/algorithm version (均为 1), uint32 frame 总长度. Payload 用显式
signed/unsigned varint、有界 UTF-8 字符串和数组编码 Record/Snapshot、来源
基线及区间统计; 128 位值编码 high/low uint64, 不 dump 内存. 16-byte footer
依次为 header+payload 的 CRC32C、little-endian uint32 总长度、`USAGEEND`.
frame 上限 512 KiB, 字符串 256 byte, Counter 1,027 个, Gauge 14 个.
字段顺序由 [format.go](../pkg/usage/format.go) 定义, 不引入数据库或压缩框架.

Host manager 在接纳身份和指标元数据前检查这些限制; Counter 和 Gauge 名称共用
一个命名空间. 新增指标或加长来源时为数值增长预留空间. 单项字符串/数组上限不
代表其最大组合也能放进一条 frame. 缺少增长空间的已保存记录仍可离线读取,
但新 live owner 打开失败, 释放锁且不改变已有字节. 已有 Gauge 的较新请求若
元数据非法, 以 `invalid` 断开连续性, 不保存非法字符串; 零、重复和更旧请求仍
不改变状态. Gauge 空来源和空状态仍可编码.

当前恢复至多读取尾部两个最大 frame 的范围, 找到最后有效自包含记录及可识别的
不完整追加. 不扫描或声明校验全部历史. 历史查询逐条验证遇到的 frame, 损坏
明确报错; 不接受错误身份、版本、长度或校验. 文件首条必须为 sequence 1.
非零分页 cursor 验证紧邻的前一完整帧及跨边界序号, 包括每页仅一条记录的情况;
不会扫描或声明校验未请求的整个前缀. 新运行保留累计端点, 重建当前
单调位置和 Gauge 基线, 不用旧单调位置与当前时钟相减.

<a id="usage-lifecycle"></a>

## Usage 生命周期与失败处理

冷启动复用沙箱 ID 和存储时，两种执行器都会检查 v1 记录能否容纳历史指标和本次运行所需的指标。例如，挂载 8 块数据盘后切换执行器，可能需要 15 个瞬时指标，超过 14 个的上限。此时用量采集报告初始化错误，保留历史记录，工作负载仍可启动。

Sampler 初始化失败时报告既有的不可用/错误状态, 释放文件所有权, 不保存或截断
checkpoint. 原有字节仍可离线读取, 新建文件可能保持为空. 该次尝试不暴露未初始化
的 live/saved 视图, 也不写入新的 closed 记录.

若初始化成功, 随后的 Host 设置或 CH 启动失败, 收尾仍按既有预算尽力读取并
保存实际 sandbox-ctl CPU/RSS. 这是 Host 进程用量, 不代表 Guest 已运行. 之前的累计值
和完整记录字节保持不变; 新 epoch 遵循[CPU Counter](#cpu-counters)的保守完整性规则. CH 未能启动
不免除已经消耗的 Host CPU.

正常退出在有界预算内尽力最终观测和保存. Manager 开始关闭时先禁止接纳新观测,
再冻结最终记录; 既有 writer 仍可在预算内完成 F 并封闭 A. 已保存的 closed
记录不代表本次收尾已完成. 重试不确定 F 可能耗尽预算, 未保存 A 或 closed
checkpoint. Usage 失败不改变业务结果. Writer
持有 pinned 文件/目录 FD, 迟到写入不能重建已删除目录, 也不能写到同名新实例.
删除不等待保存/导出成功, 不新增保留策略. Usage 不增加业务 fsync、flush、
discard、drop_caches 或懒加载操作.

异常退出可丢失未保存尾部. 五分钟是正常保存周期, 不是持续故障或存储卡住时的
无条件损失上限. Writer 只有一个执行槽, 不排队积累五分钟批次. Guest 慢盘
同样每来源只有一个槽, 内存及健康文件系统已完成的新值仍可报告, 阻塞项报告
timeout/busy. 成功保存同样不提供宿主崩溃或掉电持久化保证, 具体见[Usage 持久化与文件格式](#usage-persistence).
SIGKILL 测试覆盖进程终止, 不模拟物理掉电.

<a id="usage-generations"></a>

## 跨运行代次的 Usage

Cold 和 restore 使用当前 [Host usage 配置](configuration_zh.md#usage-policy)及同一 Host owner；[持久化契约](#usage-persistence)按逻辑 SandboxID 累计。恢复旧 S 不回滚 usage，新 SandboxID 的克隆不继承原实例文件。新运行保留累计端点，重建时钟与 Gauge 基线，不跨代次相减单调位置，也不从内存/文件系统占用中扣除恢复初值。

采样接入 Host 进程生命周期；Guest round 仅在 launch/restore ready 后开始，ctl.sock 存在不算就绪。捕获前 Host 关闭 usage 准入并断开 Gauge 连续性。Restore/attach 和捕获失败恢复遵循 [Guest 原始 usage 准入生命周期](guest-abi_zh.md#usage-observations)，包括代次隔离、阻塞 source slot、ACK/thaw 回滚和 epoch 所有权。恢复的 balloon seed 不是新 actual 观测。

<a id="usage-validation"></a>

## 可重复的 Usage 验证

存储按累计记录增长，不按秒级样本增长。记录大小取决于 vCPU/磁盘数、来源字符串和
varint 数值，应测量选定配置，不能假定固定记录大小。

| 验证对象 | 入口及范围 |
| --- | --- |
| 算术、连续性、保存与恢复 | [`pkg/usage`](../pkg/usage) 和 [`pkg/usagereader`](../pkg/usagereader) 测试 |
| 真实 Guest 生命周期与当前/保存状态查询 | [`telemetry.usage.sh`](../test/e2e/cases/telemetry.usage.sh) |
| ENOSPC、写入错误/延迟、进程终止与短运行 | [`telemetry.usage-faults.sh`](../test/e2e/cases/telemetry.usage-faults.sh) |
| Host 对文件系统缺测、CH 争用、传输故障及恢复的处理 | [`telemetry.source-faults.sh`](../test/e2e/cases/telemetry.source-faults.sh) |
| Guest producer 的执行槽和 descriptor 所有权 | [Guest usage source 测试](https://github.com/kuasar-sandbox/guest-runtime/blob/main/cmd/sandbox-init/usage_source_boundary_test.go) |

产品 E2E 使用[预备工作区测试运行器](../README_zh.md#构建与测试)，需要选定的二进制、
配套 runtime/kernel 和真实 KVM；故障用例还声明相应的 mount、跟踪和 pidfd 要求。
协议故障注入验证 Host 对被注入响应的处理，不证明 Guest 内核系统调用跨内存快照持续阻塞。
SIGKILL 和短保存周期用例不验证物理掉电持久性，也不验证默认五分钟保存周期。

### 测量采集开销

在隔离的原生 Linux 主机运行 [off/on 脚本](../test/perf/usage_perf.py)，准备 root、
KVM、文件系统工具、Go 和 `gdb`。进程检查需要配套的、保留 Go 符号的未剥离二进制。
先在源码构建环境准备 helper：

```bash
make e2e-usage-probe e2e-artifact-ref
export USAGE_PROBE_BIN="$PWD/build/e2e-tools/$(uname -m)/usage-probe"
export ARTIFACT_REF_BIN="$PWD/build/e2e-tools/$(uname -m)/artifact-ref"
export BIN=/absolute/path/to/matching/assembled/bin
python3 test/perf/usage_perf.py --densities 1,4 --seconds 30 --repeat 3
```

`BIN` 必须包含同一选定源集的 `sandbox-ctl`、`cloud-hypervisor`、`sandbox-init`、
`sandbox-runtime.bundle`、`vmlinux` 和 `flatten-ctl`。脚本在空闲、CPU、内存、多盘、
保存和集中停止负载下，对比关闭/启用采集，记录原生 CPU、各进程 `RssAnon`/`RssFile`、
FD/thread 和非 dead 的 Go G 数量、实际记录字节数、停止耗时及 exec p95/p99。
Go G 包含 runtime 系统 goroutine，不等于 `runtime.NumGoroutine`。
脚本在准入所选密度前检查可用内存。

仅在独立诊断运行中增加 `--trace`。它需要 Linux amd64、支持指令偏移的 `bpftrace`、
tracefs 权限和 initial PID namespace；可用 `BPFTRACE_BIN` 指定可执行文件。
跟踪记录唤醒、分配请求/字节、管理流量、CH API 活动/锁等待和保存 worker 耗时。
跟踪会扰动时序，因此延迟对比使用无跟踪运行。结果应附源提交、二进制身份、内核、
配置、密度、观测窗口和错误；无法获得的测量明确标为不可用。短时本地测量不能确定
生产容量或延迟保证。

<a id="related"></a>

## 相关文档

[Runtime：启动、控制、捕获与恢复](runtime_zh.md) | [Sandbox 配置参考](configuration_zh.md) | [Sandbox 与 Snapshot 制品](artifacts_zh.md) | [Guest 内存与按需恢复](memory_zh.md) | [块存储：设备、可写状态与 Checkpoint](block-storage_zh.md) | [Guest ABI：启动、应用与 Host 协议](guest-abi_zh.md) | [VMM 集成与 Cloud Hypervisor 补丁](vmm_zh.md)

[组件入口](../README_zh.md) · [构建与补丁材料](../native-deps/README_zh.md)
