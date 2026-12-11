[English](runtime.md) | [简体中文](runtime_zh.md)

# Runtime：启动、控制、捕获与恢复

`pkg/runtime` 是持有单个 MicroVM 的公开 Go 入口；`sandbox-ctl` 将相同操作适配为 Host CLI。
本页按 Runtime 对象的一生组织：准备输入、创建基础 runtime、启动工作负载、执行或捕获、关闭。
操作与状态前提，以及 Guest、VMM、内存、磁盘和资源控制器之间的协调，均由本页定义。

**Sandbox E** 保存用于冷启动的工作负载配置与磁盘图；**Snapshot S** 保存内存与 VMM
执行状态，并引用对应的 Sandbox E。用 E 启动新进程，用 S 继续已捕获的进程；具体格式见
[制品模型](artifacts_zh.md#artifact-model)。

首次独立使用时，采用选定聚合发行版中匹配的 sandboxer、Runtime 和 Kernel，按
[guest-runtime 指南](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/using-guest-runtime_zh.md)
准备 flatten 后的工作负载镜像，再生成[配置](configuration_zh.md#render-config)。
也可按 [README](../README_zh.md#构建与测试) 从源码构建。
按[运行示例](#run)选择显式冷启动、从 E 冷启动或从 S 恢复。捕获后使用新的 SandboxID
可以创建独立实例；当前没有单独的运行中 fork CLI 或 SDK，这一流程由
`snapshot --resume` 与 `run --restore` 表达。

| 任务或边界 | 阅读入口 |
| --- | --- |
| 嵌入 `StartRuntime`、`Launch`、`Start`、`Restore` 与所有权 | [Runtime SDK](#runtime-sdk) |
| 选择 CLI 命令并理解结果 | [操作入口](#operations) |
| 运行、exec、捕获、恢复或关机 | [运行](#run)、[exec](#exec)、[snapshot](#snapshot)、[export](#export)、[恢复](#restore)、[关机](#shutdown) |
| 跨资源捕获与 Host 控制 socket | [捕获屏障](#capture-barrier)、[控制协议](#control-protocol) |
| 离线组装、reset、检查与发布 | [制品](artifacts_zh.md) |
| 磁盘 checkpoint list/delete/GC 与 `Disk` API | [块存储](block-storage_zh.md#checkpoints) |
| Usage 命令与资源计量 | [资源](resources_zh.md#usage-cli) |

使用同一选定平台发行版附带的指南及匹配制品。Reader 拒绝旧 `snapshot.cfg` 磁盘图 schema；
不提供双 reader、自动迁移或任意版本恢复保证。
具体见[制品兼容性](artifacts_zh.md#compatibility)。

<a id="operations"></a>

## 操作入口

根据已有状态选择命令，并阅读对应的权威契约：

| 命令 | 输入与结果 | 权威章节 |
| --- | --- | --- |
| `--version` | 已安装程序 → 版本与 Git 身份 | `sandbox-ctl --version` |
| `run`、`run --from`、`run --restore` | Host 配置、E 或 S → 一个前台 Runtime | [运行](#run)、[恢复](#restore) |
| `exec` | 运行中的工作负载 → Guest 命令输出与退出码 | [Exec](#exec) |
| `shutdown` | 精确的运行中 SandboxID + RunID → 完成 systemd 关机 | [关机](#shutdown) |
| `snapshot` | 运行中的工作负载 → 本地 E + S | [Snapshot](#snapshot) |
| `export` | 运行中或保留的已结束磁盘 → 本地 E 或单盘 DiskV1 | [Export](#export) |
| `checkpoint create` | 启用 checkpoint 的 Runtime → 保留在本地的捕获 | [Checkpoint](block-storage_zh.md#checkpoints)、[内存保存](#checkpoint-memory-save) |
| `checkpoint list/delete/gc` | 本地 checkpoint owner → 版本清单或清理 | [块存储](block-storage_zh.md#checkpoints) |
| `disk list/bind` | 运行中磁盘表 / 声明的盘位 → 清单 / 已绑定磁盘 | [磁盘命令](configuration_zh.md#disk-commands) |
| `publish --from` | Flatten 镜像 + 配置 → 可运行 E | [组装](artifacts_zh.md#assemble) |
| `publish`、`upload-snapshot` | 冻结 E/S/Disk/checkpoint → 已发布引用 | [发布](artifacts_zh.md#publish) |
| `reset` | 精确的保留运行代次 → 来自当前磁盘的冷启动 E | [离线 Reset](artifacts_zh.md#offline-reset) |
| `usage` | 运行中或已保存的用量 → 无损 JSON | [资源](resources_zh.md#usage-cli) |
| `config` | 编写模板或 YAML 覆盖层 → 规范化 YAML | [配置](configuration_zh.md#render-config) |
| `info` | E 或 S → 解码后的制品配置 | [检查](artifacts_zh.md#inspect) |

`upload-snapshot` 是 `publish` 的兼容别名。恢复使用 `run --restore`；没有独立的
`restore`、`pause`、`resume` 或 `stats` 子命令。在线捕获默认退役源实例；需要继续源实例时选择
`--resume`。内存 checkpoint 始终退役源实例。

<a id="standalone-workflow"></a>

## 完整独立使用流程

本流程直接持有一个 VM。持久节点服务、应用模板及集群调度见
[平台快速开始](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/quickstart_zh.md)。

先准备选定本地 Kernel、Runtime Bundle 和 flatten 后 EROFS 工作负载镜像的绝对路径。
新建可写 upper 时使用内建的 `mkfs://ext4?size=1GiB` 初始化源，无需先在 Host 执行
`truncate` 或 `mkfs.ext4`。[文件系统源契约](configuration_zh.md#disk-capacity)说明容量、无 journal
格式，以及需要其他文件系统特性时如何使用外部模板。任意空白 raw 文件仍不是有效的文件系统源。
执行 exec 和捕获时，所选工作负载必须持续运行。本地操作要求
[构建与运行前提](../README_zh.md#构建与测试)列出的 Linux/KVM 权限。

1. 生成完整注释模板，替换示例路径和工作负载：

   ```bash
   sandbox-ctl config --template -o sandbox.yaml
   ```

   新建 overlay 根盘时，将 `boot.root` 设为下列内容，Kernel 和 Runtime 路径仍分别填写在
   `boot.kernel`、`boot.runtime`。这个新实例不设置 overlay `base` 或显式 `diff`：

   ```yaml
   boot:
     root:
       base: file:///absolute/path/to/app.img
       overlay:
         diff_template: mkfs://ext4?size=1GiB
   ```

   这是合入模板的配置片段，不是在同一文件中再添加一份 `boot`。
   模板的 `network: {}` 表示不创建 NIC。工作负载需要联网时，替换为 Host 提供的 TAP 或
   connector 绑定；注释中的示例不会创建该绑定。随后校验完整文件：

   ```bash
   sandbox-ctl config --config sandbox.yaml --check strict
   ```

2. 在一个终端启动 runtime：

   ```bash
   sandbox-ctl run --config sandbox.yaml --sandbox-id demo-1 --tty=false
   ```

3. 在另一个终端执行工作负载中确实存在的命令，然后捕获可复用 snapshot，并继续原实例：

   ```bash
   sandbox-ctl exec --sandbox-id demo-1 -- /bin/sh -c 'printf "guest ready\n"'
   sandbox-ctl snapshot --path-id demo-1 --output ./artifacts --resume --json
   ```

4. 投影仅含 Host 字段的恢复配置，创建独立实例：

   ```bash
   sandbox-ctl config --config sandbox.yaml --mode restore -o restore-host.yaml
   sandbox-ctl config --config restore-host.yaml --mode restore --check strict
   sandbox-ctl run --restore ./artifacts/demo-1.snapshot \
     --config restore-host.yaml --sandbox-id demo-2 --tty=false
   ```

Snapshot 命令报告已提交的 `snapshotRef` 及其 `sandboxRef`；若输出模式或位置不同于这个本地别名
示例，应使用实际返回引用。保留其完整依赖图，不能只保留别名。将 Host 配置用于另一个 SandboxID 前，
检查当前实例网络身份和可写路径。恢复实例继续捕获的进程，不重跑 Init，也不接受新的启动命令。

结束示例时，在各自持有前台 `run` 的终端按 Ctrl+C，并等待进程退出。普通自动 diff 随退出删除；
显式可写路径和 checkpoint 存储遵循各自保留规则。销毁 Runtime 不授权删除共享制品。

### 选择要保留的状态

| 目标 | 推荐操作 | 核对事项 |
| --- | --- | --- |
| 复用应用文件及配置，以新进程启动 | [在线 `export`](#export) 后用 E 执行 `run --from`；已有镜像时可[离线组装](artifacts_zh.md#assemble) | Init 和应用启动重新执行；内存及外部会话不保留。 |
| 在另一个实例继续捕获的应用 | `snapshot --resume` 后以新 SandboxID 对 S 执行 `run --restore` | 源实例继续运行；目标需要捕获时的 Runtime 身份、兼容 VMM/设备输入及自己的 Host/网络绑定。 |
| 在同一节点频繁保留捕获 | 启动时加 `--enable-checkpoint`，随后使用 `checkpoint create --checkpoint ID` | [Checkpoint 存储](block-storage_zh.md#checkpoints)保留本地磁盘版本；仅启用后端不会改变普通复制捕获。 |
| 将保留的捕获移到其他节点或共享存储 | [发布](artifacts_zh.md#publish)完整 S/E 图，使用返回引用 | 本地 checkpoint 或 holder 不是可移植备份；发布会物化选中的本地版本。保留的已发布父层仍需对应访问条件及密钥。 |

捕获已经冻结受管进程、排空块 I/O，并同步受管 ext4 文件系统。无需在每次捕获前无条件增加 Guest
全局 `sync` 或清缓存循环。与外部状态协同的应用仍需准备该状态；恢复处理器必须在捕获前安装，见
[Guest 恢复通知](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#restore-notifications)。
`--drop-caches` 是可选项，不是文件系统一致性的前提。

`--resume` 捕获失败不保证源实例仍可用。若有界重试后重新附着仍无法建立 ACK/MUX，owner 会终止
Runtime。重试前先检查操作结果和 owner 日志；剩余限制见[失败契约](#capture-barrier)。

<a id="runtime-states"></a>

## Runtime 状态与操作生命周期

[`Runtime.State`](../pkg/sandbox/runtime_sdk.go)暴露下列名称。这是 Runtime owner 的状态，
与 Guest launch fact、节点资源协议状态不同。

```mermaid
stateDiagram-v2
    [*] --> starting
    starting --> runtime_ready: StartRuntime 成功
    runtime_ready --> launching: Launch 准入
    launching --> running: ACK、MUX 和 initial started fact
    starting --> closing: 失败或取消
    runtime_ready --> closing: Close 或 VM 退出
    launching --> closing: 失败或取消
    running --> closing: Shutdown、Close、终态失败或 VM 退出
    closing --> closed: owned work 与 cleanup 已 join
    closed --> [*]
```

纯 Launch 校验失败可以保留 `runtime_ready`，让调用者修正输入；一旦进入 launching，失败即为终态。
`Stats` 可观测 ready base；`Exec`、`Snapshot`、`Export` 要求工作负载 running。`Restore` 直接重建已有
应用并返回相同公开 owner 类型，不执行新冷 Launch。`Wait(ctx)` 只等待；`Close` 退役资源并 join 保留的
退出结果。后文给出源、context、descriptor 和 callback 的详细所有权契约。

<a id="runtime-sdk"></a>

## Runtime SDK 与显式冷启动

一等 Go API 位于 [`pkg/runtime`](../pkg/runtime/runtime.go)：

```go
StartRuntime(ctx, RuntimeSpec) (*Runtime, error)
(*Runtime).Launch(ctx, LaunchSpec) error
Start(ctx, SandboxSpec) (*Runtime, error)
Restore(ctx, RestoreSpec) (*Runtime, error)
```

`Start` 依次执行 `StartRuntime` 和 `Launch`；launch 失败时关闭内部创建的 owner。
`Restore` 直接重建快照中的内存、CPU/设备状态和工作负载，在既有 restore ACK 与
MUX 屏障后返回同一种 live owner。它不会先冷启动，也不要求旧快照发送
`runtime_ready`。CLI 将既有 config/`--from` 输入转换为 SDK spec；跨进程管理命令
继续使用本地控制传输。

从 Sandbox 制品冷启动时，使用
[`sandbox.OpenRunSource`](../pkg/sandbox/run_source.go)(ctx, ref, storage, locations)
和 `source.Apply(host, presence, config.ApplyFromOptions{...})`。Apply 返回生效配置与
携带 portable source baseline、checkpoint provenance 和成对 Bundle selector 的 `LaunchSpec`，
复用 CLI 的来源解析、默认 boot 绑定与 presence-aware override 规则，不修改 host
配置，也不提前重复绑定磁盘图。source 和借用的 storage 必须保持打开，直到 runtime
退出且 `Wait` 报告退出结果，或 `Close` 完成；取消 `Wait` 不结束借用。使用 `ReplaceBoot` 时，结果不保留 source provenance 或 scoped
selector，Apply 后即可关闭 source；返回结果中的 storage 仍为借用。这些 helper
不启动 VM，也不获取 checkpoint writer。启动前由调用方另外设置 runtime host
选项、stdio 与 forwards。

把完整的 `LaunchSpec` 传入
`sandbox.DeriveRuntimeSpecWithOptions(ctx, cfg, sandbox.DeriveRuntimeOptions{Launch: launch, ...})`，
再将返回的 shape 和同一个 launch 值交给 `Start`，或依次调用 `StartRuntime`、
`Launch`。Derive 读取磁盘容量，冻结已打开 source 的 identity、输入的 portable boot refs
与选定的 host boot 路径，不打开 host kernel/runtime 文件。`StartRuntime` 解析目标
组件，`Launch` 使用这些组件的 identity 和 runtime 实际选定的 cmdline 派生新 C0，同时保留 source 工作负载和磁盘图。
Apply 后改变来源 provenance 或输入 boot refs、Derive 后改变 host boot 路径，都会被拒绝。
复制返回值会保留绑定；用 `LaunchSpecFromConfig` 重建公开字段不会。
完整的 Apply 结果也可以在并非由该 source 派生 shape 的基础 Runtime 上启动。
没有 Apply receipt 的手写 `PortableConfig` 或 `SourceBinding` 仍要求匹配 host identity。
`ReplaceBoot` 使用完整的显式 cold boot graph，并据此派生 C0。
来源记录不额外持有 reader、storage 或 checkpoint pin。

`RuntimeSpec` 包含 kernel/Bundle 绑定、额外内核 cmdline、CPU/内存及资源策略、宿主
TAP/provider/namespace 要求、console/control 设置和有序的 `RuntimeDiskSpec`。
每个逻辑盘固定名称、single/overlay 布局和逻辑容量。Overlay 展开为只读 base 加
可写 upper，single 展开为一个可写设备。所有设备固定使用既有最小 virtio feature
集合，不涉及设备热插拔。

冷启动首先从精确路径 `<配置的 kernel 路径>.sha256` 查找 kernel identity。
sidecar 是可选、可读的普通文件，上限为 4 KiB。内容只能是一条 64 位十六进制 SHA-256
摘要，或使用配置的 kernel basename 的一条无标签 sha256sum 记录
（`<digest>  vmlinux` 或 `<digest> *vmlinux`）。接受 LF/CRLF 和一个末尾换行；
多条记录、多余字段、路径和格式错误均导致启动失败。存在但无效、不可读、非普通文件或
指向不存在目标的 sidecar 都是错误。真正不存在时，所有冷启动路径都会对目标 raw kernel
完整哈希一次，包括 `run --from` 与 source 派生的 SDK 路径。目标 kernel identity
写入新 run 的 C0；E 的旧 kernel identity 不约束冷启动。
部署时可在尚未启用的版本目录中对最终**原始** kernel 执行
`sha256sum -- vmlinux > vmlinux.sha256`，并一致地安装这一对文件。
sidecar 是受信的部署元数据；Sandboxer 不会根据 CH 加载的字节重新计算摘要。
runtime Bundle identity 仍取自 footer。版本专属的 kernel 与 sidecar binding
必须从 identity 解析到 CH 实际启动使用期间保持稳定；只切换 `current` 符号链接
不能固定进行中的启动所做的全部路径查找。应使用稳定版本路径或协调切换。
启动既不生成也不缓存 sidecar。内存恢复保留原始 C0，既不打开外部 kernel，也不读取其 sidecar。

`LaunchSpec` 包含工作负载 root/data artifact 引用与可写路径、Guest
IP/MTU/路由/hostname/interface、mounts、持久与临时 files、init、完整 process 配置
（含 plugins、user、restart、PID namespace 和 cgroup delegation）、stdio、forwards
及 artifact 访问上下文。`LaunchSpecFromConfig` 保留完整配置 ABI。
`Credentials` 通过 `ArtifactCredentials{Config, CustomerKey}` 创建自有 storage，
不读取或修改环境变量。也可借用 `Storage`、`Fetcher` 和 Bundle selector；调用方必须
保持它们打开且不变，直到 `Wait` 返回退出结果或 `Close` 完成；取消一次 `Wait`
不结束借用。Runtime 释放 SDK 创建的 reader、storage 和
自动 diff，不删除调用方指定的 diff/template 路径。继承的 cgroup 和 forwarding FD
采用借用或复制方式。Kernel/Bundle 路径及 artifact 输入在借用期间必须保持可读且不变；
SDK 通过 TAP handoff 收到的 FD 归 Runtime 所有。Forwarding
socket 路径必须尚未使用；已存在时 bind 失败，不删除原路径。

基础启动在 CH boot 前建立未绑定设备。元数据可用，但数据请求立即以 IOERR 完成；
未绑定请求不伪造零、不无限重试，也不成为 runtime-fatal storage error。
Launch 先准备并验证全部 backend，再以一个原子发布点绑定整个集合。每个分段 virtio
请求只使用同一个 binding view。发布后 Guest 才组装工作负载 root 并 switch root。
绑定后的 backend 保留 COW writeback fatal hook、context-aware I/O、统计和 snapshot view。

`Launch` 只接受一个工作负载。纯输入/状态校验失败可不消耗机会；进入 `launching`
后失败或取消会终止 Runtime，不能替换为另一个工作负载。绑定本次 token 的初始 started 事实通过 ACK/MUX 屏障后，
与 Close、取消和 CH exit 一起确定唯一 launch 成功结果。它保留既有启动就绪语义，
不证明目标 execve 成功或应用健康。`runtime_ready` 后等待分配工作负载的时间不计入
launch 执行超时。基础 Runtime 保持资源 reservation、controller heartbeat 和资源统计，
但不会在 launch 前报告工作负载 ready 或 Settled。

SDK 冷启动在 `launch.start_timeout` 与操作 context 下等待 `launch_ack`。
ACK 后 `timeouts.app_start` 是可选整体期限：省略、空值或 `0` 不增加期限；
正时长选择有界等待；负数/非法值为配置错误。仅正数创建 timer。
`DefaultAppStartDeadline` 保留为已弃用零常量，不可无条件传给 NewTimer。
Socket `timeouts.app_notify` 和其他阶段策略保持各自语义。

Host 提供唯一初始 Launch token。Guest 在真实启动/终止边界记录 pending、started、
failed 或 exited。快速 app_started 和既有 Pinger 的已校验 Pong 将同一事实送到
统一确认入口。PID 存在、Ping 可达或 restore 的固定 running 字段都不充分。
成功要求 ACK 和 MUX；failed/terminal 也可结束 ACK 前等待。旧 token 被忽略，
非法状态失败，迟到 started 不能覆盖确定终止错误。

未启用 systemd、且不带托管 readiness 或 checkpoint 所有权的独立 `sandbox-ctl run` 可能在运行态确认
前完成短任务。相同 Launch token、实际已启动的 PID 及成功退出终态即使早于 Host
ACK/MUX 发布也会被保留；两道屏障均完成后，才可直接等待正常 VMM 退出和清理，不
发布 ready。迟到的 started 事实不能覆盖该终态。公共 SDK Launch/Start 和托管 readiness
仍要求确认运行态；取消、缺失启动证明、失败及清理错误不转换为成功。

Commit 按既有 readiness/Runtime 锁顺序检查 owner/operation 取消、Runtime 状态、
永久读取错误与当前事实；在用户回调前发布内部完成信号。回调阻塞不影响 Launch、
Pinger Pause/Stop 或管理连接 join。Pinger 仅发布有界事实，回调在 tick 外、通知
连接关闭后执行。成功与期限/取消/退出保留唯一线性化结果。

新 Launch 在 LaunchSpec/apply 前要求 runtime-ready hello 的
`initial_launch_state_v1`。需一起构建 sandbox-init 和 runtime Bundle；用于新
Launch 的预热 Guest 同样升级。缺能力明确失败，不回退两秒策略。旧 Host 忽略
Guest 新字段。已有应用的普通 restore 保留 restore/attach 语义，不消费旧 token
作为新 Launch 事实。Host 升级无法替换 snapshot 中的 init。Primary restart 保持
已完成初始事实及原监督/通知语义。

当前支持的预热边界是仍存活的 `runtime_ready` 实例随后执行 Launch。SDK 在
running 前拒绝 Snapshot/Export；尚无工作负载的 Guest 拒绝 restore/attach/quiesce。
“保存预热内存、恢复后再 Launch”不是已实现的 API。若其他生命周期提供这种状态，
新 Launch 仍须满足 Guest 能力要求；这不代表可以升级旧 snapshot 内的 init。

默认 PingFatalThreshold 仍为零。无限恢复可能持续持有资源，直到取消/Close、
永久错误或真实 VM 退出。正数 AppStart 或显式 PingFatal 选择有界终止，不能同时
保证无限恢复。Portable 制品不含宿主策略，Builder 保留外层 work deadline。

Operation context 限定 startup、launch、restore、live operation 和单次 wait。
成功返回后取消 startup/launch context，不会杀死 Runtime 或使后续 lazy read 失效。
取消 `Wait(ctx)` 只取消该次等待；清理后重复 Wait 观察同一份保留的 `ExitResult`。
并发、幂等的 `Close` 由唯一 owner 退役 VMM，在 CH exit 前保持 backend
存活，等待自有工作退出后释放 storage。SDK 不安装 OS signal handler。CLI 注册
SIGTERM/SIGINT，并保留第二次 signal 立即升级的行为。CLI 也通过
`stdio.Mode.WindowChanges` 提供 SIGWINCH；SDK 只消费该 channel，不注册 signal。
清理会取消并等待空闲 input pump，不关闭继承的 stdin。桥接期间每个输入 FD 只有一个消费者。

对 systemd 环境执行 Guest 正常关机时，使用
[`Runtime.Shutdown` 或 `sandbox-ctl shutdown`](#shutdown)；`Close` 仍负责物理清理。

Live `Exec`、`Snapshot`、`Export`、`Stats` 直接调用 owner。Exec 返回调用方负责关闭的
Guest MUX connection 及协商后的 stdio spec。Capture 复用既有 `ctl.Request` 选项和
E/S 输出 schema，不序列化为 CLI 命令。Exec 与 capture 要求工作负载已运行；资源统计
也可在基础状态使用。SDK 不包含 scheduling、placement 或 runtime pool 策略。

普通 CLI adapter 在启动基础 Runtime 前预检已知工作负载输入；使用拆分 API 的调用方
可稍后提供这些输入：

```text
StartRuntime: 校验 shape 和 boot binding；保留 host identity 事实与 source 祖先记录
  -> 预留资源并获取宿主网络
  -> 创建 memfd/UFFD、固定未绑定 vhost 设备及 control server
  -> spawn CH -> Guest 基础初始化 -> runtime_ready
Launch: 解析工作负载输入，并从已保留的宿主 identity 形成完整、不可变的 portable C0/provenance
  -> 准备全部 storage -> 校验全部设备 -> 发布 binding
  -> 发送 launch -> 组装工作负载 root -> switch root/configure
  -> launch_ack/MUX -> app_started/ready
Close 或 exit: 回收 CH -> 等待自有服务/工作退出 -> 关闭保留的资源
```

CLI preflight 中可预测的 config/ref/format 错误仍在 VM 副作用前失败。拆分 launch
必然在基础 VM 已存在后解析工作负载 artifact。C0 在完整 launch 输入已知时写入一次，
早于 Guest 消费工作负载，之后保持不变。`runtime_ready` 后 Launch 不再查询
kernel、sidecar 或 Bundle identity，即使这些路径名发生变化；新 Runtime 会重新解析。
对 source 派生的 shape，`Start` 在创建 VM 前验证匹配的 source/C0；分阶段
`Launch` 在 checkpoint 合法物化、改变磁盘图和 provenance 前检查同一绑定。
来源输入被拒绝时，ready base 仍可接受修正后的 `Launch`。Source 冷启动使用目标
kernel/runtime identity 派生 C0，并保留生效的 source 磁盘图和 provenance。
没有 Apply receipt 的手写 `PortableConfig` 仍采用严格匹配：kernel ref 必须与保留的
host kernel ref 一致，runtime 必须匹配保留的 digest scheme 和 digest；runtime basename
只是查找提示。不带 `SourceBinding` 的本地 `PortableConfig` 仍受支持。
CLI 显式 cold `run`、`--from` 与 `--replace-boot` 经 `Start` 复用 preflight identity，
避免二次扫描。内存恢复保留原始 C0，不要求外部 kernel 文件、sidecar 或 cold-start projection。
这一身份保留规则不允许改写运行中 runtime Bundle 的 pmem 后端内容；
Bundle 的既有生命周期要求仍然适用。

<a id="run"></a>

## `sandbox-ctl run`

runtime 自己持有 `<RunRoot>/<PathID>/<SandboxID>.pid` 及其进程关联的 POSIX 锁。cold、`--from` 和 restore 在发布运行文件、资源准入之前取得该身份；竞争启动失败不得截断已有 PID 文件或删除存活实例的 RunDir。目录清理完成后才释放身份锁。这是执行身份，不是另一套资源预留。旧的同 PID exec 启动方式仍可使用；常驻任务父进程不能冒充 runtime PID 文件的所有者。

三种输入模式严格分离:

```bash
# Explicit cold start.
sandbox-ctl run --config sandbox.yaml --sandbox-id s1

# Cold start from Sandbox E.
sandbox-ctl run --from ./s1.sandbox --config host.yaml --sandbox-id s2

# Cold derivation from Sandbox E defaults with a completely new boot graph.
sandbox-ctl run --from ./s1.sandbox --replace-boot \
  --config replacement.yaml --sandbox-id s2-rebased

# Resume memory execution state from Snapshot S.
sandbox-ctl run --restore ./s1.snapshot --config restore-host.yaml --sandbox-id s3
```

RunRoot/BaseRoot 是调用级根目录，RunDir/BaseDir 是本次 Sandbox 的实际目录。
`SandboxID` 始终是逻辑身份；`PathID` 仅是两个 root 下共同使用的目录 leaf：

```text
pathID  = PathID（若显式给出），否则为 SandboxID
RunDir  = RunRoot/pathID
BaseDir = BaseRoot/pathID
```

例如 Build phase 可保留全局唯一 SandboxID，同时使用固定私有目录：

```bash
sandbox-ctl run \
  --config phase-a.yaml \
  --sandbox-id build-01-phase-a \
  --path-id a \
  --run-root /run/sandbox/builds/build-01 \
  --base-root /var/lib/sandbox/builds/build-01
```

PathID 必须是非空、安全的单一路径分量，不能是 `.`、`..`，也不能包含
`/`、`\\` 或 NUL。它不与 SandboxID 比较，也没有 PathID→SandboxID 映射。
root/data disk 的默认 writable diff 位于 PathID 派生的 BaseDir，但文件名继续
使用逻辑 SandboxID，例如
`BaseRoot/a/build-01-phase-a.overlay.diff` 与
`BaseRoot/a/build-01-phase-a.disk0.diff`。cold、`--from` 和 `--restore` 使用同一
规则。Sandbox 正常退出只清理当前 PathID 的 RunDir 和 owned diff；不会递归
删除传入的 RunRoot/BaseRoot 或 sibling PathID。

`--from` 与 `--restore` 互斥. `--config` 在三种模式中的所有权不同:

- 普通 run:完整显式 cold config.
- `--from`:host/instance overlay;portable workload 来自 E.
- `--from --replace-boot`:E 只提供 non-boot portable defaults;host config 必须提供完整 boot.
- `--restore`:host-only restore bindings/policy;执行状态和 portable workload 来自 S 引用的 E.

`--config a.yaml:b.yaml` 继续按顺序 merge. `SANDBOX_CONFIG` 可替代 `--config`. `LoadConfigBytesWithPresence` 为 config-socket 等内存入口提供相同的 presence-aware 规则.

`--from` 和 `--restore` 支持:

- raw absolute/relative local path;
- scheme-qualified local tarstream;
- `manifest://<key>`;
- `file://<bundle>@manifest:<key>`;
- Bundle 默认 root key 推导;
- named `--ref-location name=file:///absolute/path`.

`run` 的 stdio、TTY、console、`--ready-fd`、connect forward 和资源参数在三种模式中保持相同 host 控制语义. Memory restore 不重新发送 cold launch spec.

<a id="run-control"></a>

### 进程所有权、终端 I/O 与就绪通知

`run` 持续在前台拥有 VM，直到退出与清理完成。无人值守运行时由进程管理器托管。
`--run-root` 默认为 `SANDBOX_RUN_ROOT` 或 `/run/sandbox`；`--base-root` 默认为
`SANDBOX_BASE_ROOT` 或 `/var/lib/sandbox`。后续本地命令应使用同一个 run root 和 PathID。
`--ch-binary` 显式选择 VMM；未指定时依次查找 `SANDBOX_CH_PATH`、sandbox-ctl 所在目录和 `PATH`。

| 选项 | 效果 |
| --- | --- |
| `--tty` / `--tty=false` | 强制终端或管道模式。未指定时，stdin/stdout 都是终端且没有显式管道选项才自动选 TTY；强制 TTY 要求两者均为终端，并拒绝管道选项。 |
| `--stdin`、`--stdin-from FILE` | 启用 Guest stdin；管道模式默认接 `/dev/null`。指定输入文件会启用 stdin。 |
| `--stdout`、`--stderr` | 管道模式默认启用；显式 `false` 丢弃对应输出。 |
| `--stdout-to TARGET`、`--stderr-to TARGET` | 将 Guest 输出写入文件或独立 journal 目标；不能同时禁用该输出。 |
| `--console off\|default\|file=PATH\|journald=TAG` | Guest 内核控制台；默认写入 Host stderr。 |
| `--log-to default\|journald=TAG` | 组件诊断；默认写入 Host stderr。结构化字段及失败行为见[输出目标](configuration_zh.md#journal-output-targets)。 |
| `--ready-fd N` | 将继承且可写的 `N >= 3` 描述符交给 CLI 发送启动事件；发送 `ready`、交付失败或清理后关闭。 |
| `--stats-interval DURATION`、`--stats-json FILE` | 按周期输出 lazy-I/O 诊断日志（默认 `30s`，零禁用），并可在退出时写出 backend/UFFD 报告。Usage 计量使用[独立的命令与启用策略](resources_zh.md#usage-cli)。 |
| `--ping-fatal-threshold N` | 连续 N 次健康 ping 失败后结束 VM；默认零关闭此阈值。需要把无响应视为失败时，同时设置有界 `timeouts.ping`。 |

显式参数优先于环境变量 `SANDBOX_STATS_INTERVAL` 和 `SANDBOX_PING_FATAL_THRESHOLD`；
参数与环境变量都未设置时，才分别使用默认值 `30s` 和 `0`。

脚本中使用 `--tty=false` 并显式选择输入输出。`exec` 使用相同的终端/管道选项；控制台和
run 组件日志仍由 `run` 管理。显式 `--stdin=false` 与 `--stdin-from` 冲突，禁用某个输出也与
该输出的目标设置冲突。

就绪描述符依次输出 `control_ready\n`、`ready\n`、EOF。`control_ready` 表示 Host 控制 socket
已可用；执行工作负载操作前等待 `ready`。在 `ready` 前 EOF 表示启动通知不完整。Ready 表示
Runtime 启动屏障已通过，不证明应用健康；恢复时也不表示重新启动了进程。EOF 后拥有 VM 的
`run` 进程仍持续运行。

重复 `--connect LOCAL:TARGET` 可创建 Host 本地 Unix 监听入口，每条连接使 Guest 连接 TARGET。
LOCAL 是未使用的 socket 路径，或已经监听并继承的 `fd=N`；TARGET 为 `host:port`、
`/absolute/socket` 或 `@abstract`。`LOCAL::TARGET` 选择 Guest accept 模式。该通道使用
vsock/MUX，不配置 TAP 路由，也不受 virtio-net QoS 控制；详见
[Forward 会话语义](guest-abi_zh.md#forward-sessions)。

消费 Live 引用时，使用 `run --enable-checkpoint` 并提供匹配、可重复的
`--live-from [name=]uds:/path|tcp:host:port|fd:N`。接收方把所选内容保存到本地前，来源服务必须持续
可用；具体步骤见 [Live 发布流程](artifacts_zh.md#live-publish)。

<a id="shutdown"></a>

## `sandbox-ctl shutdown`

此操作使运行中的 systemd 环境正常关机，并等待 VM 退出。从对应 `run` 调用的日志获取精确
RunID，也可在启动时用唯一的 `run --run-id` 指定。PathID 选择 socket；owner 同时检查 SandboxID
和 RunID，旧 RunID 不能停止后继实例。成功退役后命令以 0 退出，不输出成功 payload；错误写入
stderr，并返回非零退出码。

`Runtime.Shutdown(ctx)` 请求 Guest 正常关机并等待真实退出结果。受理后关闭新的工作负载
操作准入，重复请求共享首次锁定的期限。调用方取消只结束自己的等待，不撤销已受理
动作。ACK、EOF 均不代替实际 VMM Wait。冻结中或已提交的冻结捕获源拒绝正常关机，
已有清理路径可直接销毁它，不隐式 thaw。

systemd 环境的 Guest 会单独报告环境 PID 1 的实际 Wait 结果，与主进程退出事实分开。
owner 在 ACK 前保存该终态，S 恢复也走同一路径。即使 CH 随后以 0 退出，环境故障仍
保留为失败的 `ExitResult`。自然退出或正常 `Shutdown` 缺少终态报告时返回观测错误；
发起关机本身不足以证明 manager 的结果。物理 `Close` 与已提交捕获源退役不要求
Guest 继续执行或补发报告，也不能清除已经报告的故障。正常 PID namespace reboot
可能在诊断事实中保留真实信号；成功与否依据已观察的环境终态，不伪造主进程退出码。

G 采用 Guest 实际使用的宽限（正整数 wire 秒，否则 10 秒），F 为内部 5 秒：Guest
阶段最多 G + F，随后 VMM 收敛至总计 G + 2F；调用方较短期限同时收紧两阶段。独立
VMM timer 早于 memory.high 准备和 API 请求，第二次 signal 仍立即升级。强制退役
返回错误；未被实际回收的进程不会报告为已释放。

Guest 正常 `Shutdown` 仅针对运行中的 systemd 环境；direct 仍遵循原有
StopUnit/物理回收路径。direct 对正常 Guest shutdown API 返回 unsupported，
不会改变运行状态。本机 API `ctl.Shutdown(ctx, socket, ctl.ShutdownTarget{SandboxID, RunID})` 绑定精确
执行代次。`Runtime.RunID()` 返回该值；CLI run 会记录它，省略 `--run-id` 时自动产生
新值。单独设置此身份不会开启磁盘保留。例如：

```bash
sandbox-ctl shutdown --sandbox-id demo --run-id RUN_ID --path-id demo
```

`--timeout` 使用 Go duration，例如 `--timeout 30s`；零使用 owner 的时限，正值只能缩短时限。连接、写请求和读取 `shutdown_accepted` 合计共享
5 秒；受理帧携带首次 owner 的本机单调时钟绝对截止时间，此后客户端仅等至它与
调用方期限中较早者读取 `shutdown_done`。无响应或旧 owner 会有界返回 transport/
unsupported 错误。受理帧丢失、连接断开不会撤销停止。owner 开始前已脱离最终回复
连接的清理义务，所以快速退出不会提前关掉回复，也不会与关机等待互锁。

<a id="restore"></a>

## Memory restore 数据流

`run --restore S` 只处理真正的 memory Snapshot:

```text
T0 parse host config with presence
T1 open carrier and strict-parse S
T2 parse canonical snapshot.cfg
T3 open S.sandbox_ref and strict-parse E
T4 apply restore host-only rules to E config -> immutable lifecycle C0
T5 select a matching runtime binding and check disk sources
T6 atomically write run-dir C0
T7 bind self and reconstruct root/data disks from E
T8 create memfd and layer S.memory over S.from_refs
T9 create UFFD/va_report endpoints and CH restore argv
T10 start CH from config.json/state.json
T11 transfer UFFD descriptor(s) and complete restore handshake
T12 轮询 GET /vm.info，直到已恢复 VM 明确处于 Paused
T13 /vm.resume
T14 establish restore MUX and resume original process
T15 settle balloon/resource observation
T16 start pinger,forward,sensor and steady lifecycle
```

Cloud Hypervisor v51.1 会在 CLI 提交 `VmRestore` 前绑定 API socket，因此 socket
可连接不代表 restore ready。`vm.info` 的 Paused 检查是既有外部 `/vm.resume`
之前的正确性 barrier；只有该版本的结构化 VM-not-created 响应和 socket 尚未监听
可视为 pending。`timeouts.api_ready` 覆盖整个 barrier，包括连接成功但响应阻塞；
`timeouts.ch_api` 独立约束后续 resume 响应，`timeouts.restore` 独立约束 Guest
restore ACK 与 MUX 建立。因此，API socket 已连通仍不足以允许执行 `/vm.resume`。

Restore不会:

- 从 `snapshot.cfg` 读取 disk graph;
- 对 zero memory执行 cold start;
- 重跑 init/files/launch/plugin;
- 把 E的 `config.json` 当成新的 process launch request;
- 更新 memory parent或C0作为 re-snapshot side effect.

Host-only 允许项包括 network provider/current identity、cgroup/controller、allocatable
CPU/memory 与 resource enforcement、runtime actual path、active diff/template、restore
prefetch 和 timeouts。旧版 `boot.kernel` 字段仍被接受但会忽略：运行中的 kernel 已捕获在 S
中，不需要外部 kernel 文件或 sidecar。E 的原始 C0 保留 kernel/runtime identity、immutable
disk graph、capacity identity、`deflate_on_oom` 和 network topology。
见 [PortableSandboxConfig](artifacts_zh.md#portable-config)。

内存恢复预检查也通过
[`restore.ResolveRuntimeBinding`](../pkg/restore/runtime.go) 公开。首先检查传入的
`boot.runtime` 文件，沿用既有 bundle 封装校验，并将 **digest scheme + 尾部声明的 digest**
与 E 比较。basename 只是查找提示，因此同一声明 identity 使用不同文件名也会立即成功，
不访问第二候选。若文件缺失、不可读、格式错误或 identity 不匹配，只尝试一个同目录文件：
传入路径的父目录加 E 中已经验证的 runtime basename。查找目录不取自默认文件的软链接
目标或 Snapshot S 的位置；不扫描目录、不下载，也不重复检查相同候选。
两个候选执行相同校验；均失败时保留遇到的原因。只有所有候选都缺失或 content identity
不同时，错误才匹配 `restore.ErrRuntimeIncompatible`；格式、I/O 和取消失败保留自身错误。
非法 ref 配置、取消以及后续磁盘、网络、VM 错误不触发 runtime 回退。
未提供 runtime 绑定时，保留既有本地 E 来源目录默认绑定。
这一双候选规则属于内存恢复；冷启动使用选定的 host boot bindings。

无论哪个候选通过，都将选定的本机绝对路径同时用于本次 runtime 绑定和生成的
`snap-state/config.json` 中的 `pmem[0].file`。捕获的 pmem 必须符合既有单 runtime
设备结构，且 file 字段非空。只改变该 file 字段，设备 ID、可选 size 及其他属性、
`state.json`、原始 S/E 和节点默认配置均不改变。旧绝对路径无需存在。
同目录自动回退要求不同版本 runtime 以不同文件名保持不可变且可用；显式匹配的
旧文件绑定也可使用独立版本目录，见 [v1/v2 升级示例](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/using-guest-runtime_zh.md#节点升级)。恢复不新增
整份 EROFS 重哈希或 runtime 复制。既有 `snapshot.restore.sh` 验证：即使 WORK 所有的
捕获 runtime 和 kernel 文件都已删除，且不存在同目录回退文件，配置的不同 basename
runtime 仍会因 identity 相同而被选中。它还检查 pmem 选定路径、源制品与 host 输入不变，
以及 Guest ready 和执行继续。Resolver 单元测试覆盖主候选 identity 不同时的同目录回退。

Runtime 查找与捕获不要求文件扩展名。集群 runtime 列表发现规则由 Orchestrator 管理，
不会约束这些单节点操作。显式 host `boot.runtime` 和 `boot.kernel` 绑定中的
`@runtime` 按本机文件名的字面量处理；快照元数据只在制品引用上下文中解析。
Portable identity 仍要求原始 basename 与 digest，C0 中不接受末尾附加的快照声明。

Prepared workspace 的
[`snapshot.runtime-compat.sh`](../test/e2e/cases/snapshot.runtime-compat.sh) 对 `.erofs`、
`.bundle` 后继续追加版本、以及普通 `.bundle` 名称执行捕获、恢复、Guest exec、再次
内存捕获、再次恢复。仅存于 Guest 内存的随机 token 与递增计数器共同验证原进程恢复，
避免冷启动误通过。两次恢复均保持生产端 Cloud Hypervisor 和已捕获的 Guest Linux。
若需同时验证真实 v0.1.9 生产端，在 E2E workspace 下准备
`fixtures/runtime-v0.1.9-capture`，包含 `sandbox-ctl`、`cloud-hypervisor`、`vmlinux`、
`sandbox-runtime.erofs`、内容为 `v0.1.9` 的 `version` 文件，以及覆盖这些文件的
`SHA256SUMS`。用例先校验制品；缺少该目录时明确报告未执行跨版本场景，当前制品
往返测试不能代替跨版本验证。手工测试 workspace 可用已经核验的 v0.1.9 制品
设置 `V019_BIN` 和 `V019_RUNTIME` 后准备：

```bash
fixture="$E2E_WORKSPACE/fixtures/runtime-v0.1.9-capture"
install -d "$fixture"
install -m 0755 "$V019_BIN/sandbox-ctl" "$V019_BIN/cloud-hypervisor" "$fixture/"
cp "$V019_BIN/vmlinux" "$fixture/vmlinux"
cp "$V019_RUNTIME" "$fixture/sandbox-runtime.erofs"
printf '%s\n' v0.1.9 > "$fixture/version"
(cd "$fixture" && sha256sum sandbox-ctl cloud-hypervisor vmlinux sandbox-runtime.erofs version > SHA256SUMS)
```

用例仍需要 prepared workspace 中架构匹配的制品、image、KVM、TUN 和 userfaultfd。
创建 fixture 不代表已执行或通过跨版本验证。

从 S0 恢复后：

```text
C0 = E0 portable config
memory parent = S0

next snapshot:
  E1 = Export(C0,current disks)
  S1 = memory self + from_refs=[S0,...] + sandbox_ref=E1
```

显式冷启动或从 E 冷启动后，内存父层列表为空。`snapshot --resume` 不会把刚生成的 S1 改为当前内存父层。

<a id="exec"></a>

## `sandbox-ctl exec`

```bash
sandbox-ctl exec --path-id a --run-root /run/sandbox/builds/build-01 -- /bin/sh -c 'id'
```

`--cwd` 选择 Guest 工作目录；重复 `--env KEY=VALUE` 提供命令环境项；`--user` 选择 Guest
用户名或 `uid[:gid]`。未指定 user 时使用 root，未指定 cwd 时使用 Guest 根目录。例如工作负载
具有 `/bin/sh` 和用户 1000 时：

```bash
sandbox-ctl exec --path-id demo-1 --tty=false --user 1000:1000 \
  --cwd /workspace --env MODE=check -- /bin/sh -c 'id; pwd'
```

Guest 命令放在 `--` 之后，其后的 flag 属于该命令。Exec 返回 Guest 退出码（被信号终止时为
128 + 信号编号），同时遵循下文的输出/传输失败规则。[终端与流选项](#run-control)独立作用于
本次 exec 会话。

local exec 可只给 `--path-id`；若同时给
`--sandbox-id build-01-phase-a --path-id a`，仍只拨号
`RunRoot/a/ctl.sock`，请求本身不增加 SandboxID 或一致性检查。未给 PathID 时
继续使用 `RunRoot/SandboxID/ctl.sock`。

`exec` 通过当前 ctl/MUX 创建 sibling process. Export 和 snapshot 先停止接纳新的 exec 和转发会话。若排空 Pinger 或建立 Guest 管理连接失败，保留原有 MUX 和已接纳的会话，包括仍在握手的转发。Host 开始写入 quiesce 请求后，即使丢失回执也要清理会话并恢复原机。quiesce 会终止执行中的 exec，恢复后不会自动重跑。应用 cgroup thaw 后，原 VM 上的参与者完成 resume，每个内存恢复实例中的参与者完成 restore。随后 Guest 重新开放 exec、forward、plugin 和应用重启，再向 Host 发送 ACK。详见 [Guest 生命周期约定](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#lifecycle-hooks)。 Host 在 ACK 与本端 MUX 建立后发布 ready,不会暴露仍处于 quiesce 的 exec gate. Guest mem_report 仅在 ACK 与 guest MUX 建立后恢复. Thaw 失败不发 ACK;ACK 失败不撤销已经完成的 thaw,仍由现有 host recovery/terminal-cleanup 路径负责. Guest `attach` 是幂等恢复操作;host 在 request/ACK 边界不明确时立即重试一次,且整个 dial/ACK 过程受 lifecycle context cancellation 控制.

Guest 等 exec 输出到达真实 EOF 后才发送 `EXIT_STATUS`，不设置固定的退出后排空
超时。若后代进程仍持有 stdout/stderr，直接子进程退出后 exec 仍会等待 EOF 或
客户端取消。Host 等待 MUX 完成，并排空已缓冲的输出后才返回。输出复制失败、
自有输出文件的 Close 失败或 MUX 传输/协议错误都会报告，并阻止返回 exit 0；
命令已经返回的非零退出码保持不变。清理时正常取消或 reset stdin 不属于输出失败。
该完成契约适用于 exec；主应用的 run/attach 生命周期保留现有清理策略。

远程授权 exec 使用 `pkg/ctl.ServeExecTunnel(ctx, options)`,固定以下顺序:

```text
Authorize -> AcceptDownstream -> ReadExecRequestFrame -> AuthorizeRequest
          -> DialBackend -> write frame.Raw once -> duplex relay
```

Request gate 通过前不得拨号 backend 或触发 Sandbox lifecycle. 首帧的 JSON payload 上限为 64 KiB，另有四字节长度前缀；必须是单一、字段集严格且无 duplicate 的 `exec_request`，包含非空 `exec.argv` 数组；读取最多等待 10s,调用方只能缩短. 通过后原始 frame 只写入一次,不 decode/re-encode. 已识别的 request/backend rejection 只对外返回脱敏 `exec request rejected`;`ProxyExec` 仅保留给已预连接 backend 的调用方.

<a id="snapshot"></a>

## `sandbox-ctl snapshot`

`snapshot` 从运行中沙箱捕获普通本地 E+S，必须提供 `--output`。成功捕获默认**退役源 Runtime**；
需要继续同一实例时设置 `--resume`，冻结来源读取结束后才恢复它。其他默认值为 `mode=local`、
`merge-ref=true`、`drop-caches=false`、`timeout=0`。捕获超时使用整数秒，例如 `--timeout 30`；
零表示客户端等待不设期限。即使使用 versioned 后端，普通捕获也不创建 checkpoint 版本。

下面示例使用 Python 3 提取返回的 S 引用，再将捕获结果发布到配置的 Manifest Store：

```bash
sandbox-ctl snapshot --path-id a --output /artifacts/capture --json > capture-result.json
SNAPSHOT_REF=$(python3 -c 'import json; print(json.load(open("capture-result.json"))["snapshotRef"])')
sandbox-ctl publish --source-dir /artifacts/capture --manifest-config manifest.yaml --json "$SNAPSHOT_REF"
```

从第一步 JSON 的 `snapshotRef` 取得冻结来源；`sandboxRef` 是同一次捕获关联的 E。捕获 JSON 分别为 `{snapshotRef,sandboxRef,removedRefs:[]}` 和 E-only 的 `{sandboxRef,removedRefs:[]}`。本地引用保持 basename 与身份 selector，来源目录由调用方另行保存。CLI 直接使用 runtime 的完整配对，不重开 S 猜测 E；JSON 模式的时序统计写入 stderr。

`--drop-caches` 与 `--merge-ref` 仅用于内存捕获。`merge-ref=false` 保存当前工作集、必要的 Zero 和符合条件的历史层；默认 true 合并相应历史。磁盘归并独立处理。`PathID` 只定位控制 socket，同时提供 SandboxID 不增加身份一致性检查。

受管理版本使用 `checkpoint create --checkpoint ID --snapshot=true`；创建目录由 owner 派生。内存 checkpoint 必须有可保留的冻结内存 holder，托管场景还需退役许可；不支持时在冻结前失败，不同步降级，也不接受 resume。普通临时 Builder 使用上述普通 snapshot。 整机创建的 JSON 包含 `checkpointId` 和冷启动根引用，内存 checkpoint 还返回快照根引用。

<a id="checkpoint-memory-save"></a>

### 命名 checkpoint 的内存保存

已启用 checkpoint 的 Runtime，在本地输出、不带 `--resume` 的
`checkpoint create --checkpoint ID --snapshot=true` 中采用冻结内存 holder，内存与磁盘共用该 ID。
在实例启动时使用 `--enable-checkpoint --checkpoint-mode=local|bundle` 固定新内存转储的格式，默认 local，冷启动和 restore 一致。显式 checkpoint-mode 必须同时启用 checkpoint。所有 `checkpoint create` 都在捕获前拒绝操作级 `--mode`；普通 snapshot/export/publish 保留各自的 mode 选项。
操作固定小型内存描述、停止 CH 并释放普通运行资源后返回；原进程继续保存本轮选中的
内存页面。冻结内存释放前保留对应资源额度，Runtime 退出不等于内存额度已归还。

转储期间，恢复和发布通过只读 memfd 读取冻结数据；同一条 SCM_RIGHTS 消息同时传递
memfd 与 RAM lifetime pin。文件发布后，读者主动切换，等待在途读取结束，关闭旧 RAM
FD/映射，再关闭 pin；不对共享 pin 显式解锁。新 VM 始终使用自己的可写 memfd。
文件读者和确认重试只保留普通 GC 保护，不继续持有 RAM pin。

临时 socket 位于规范化 RunDir 旁独占创建的平级目录
`RunRoot/.km-<identity-hash>-<random>/m.sock`，固定短前缀不追加 PathID。
持久捕获记录绑定准确绝对路径、目录 dev/inode、不可变身份 marker 及目录锁。
正常运行收尾完整删除 RunDir；holder 只清理经过验证的本代目录，不访问后继 RunDir
或父目录。创建平级目录要求 RunDir 父目录可写；权限不满足时在提交前明确失败，
不回退到运行目录。内存读者仍持有 checkpoint pin 时，管理端延期垃圾回收并完成普通
运行资源清理，不等待保存，也不放宽读者保护；详见[选择性清理](artifacts_zh.md#checkpoint-history)。

同一 SID 可以同时存在多个 holder，新的暂停不等待旧 RAM 释放，Bundle 与 tarstream
行为一致。`noWaitForPreviousMemorySave` 与 `NoWaitForPreviousMemorySave` 保留为
兼容输入，不再触发前轮等待或 pending 冲突。恢复从权威节点库存接管该 SID 所有未
结清额度，与所选 checkpoint 或分支无关：Q = B + ΣRi。每份 Ri 按准确 capture 只计
一次并留在原 SourcePool，新 B/cache 由目标池准入。ReservationMemory、balloon、
StateSync、Guest Capacity 和 startup 仍只表示本代 B，下一轮也只把 B 转为新 Ri。
名称删除或 FileReady 不直接减账，准确 RAMReleased 证明持久结算后才扣除对应 Ri。
旧捕获丢失不阻止从完整来源恢复的后继再次暂停，但剩余 RAM 仍须凭释放证明结算。

receipt v2 将 SID 账户头的 holding/adopting/active 与各捕获的
prepared/held/settled 分开。`checkpoint_memory_handoff_v2` 使用定长 account ID/
revision 和 handoff 身份，不把全集塞进 64 KiB 帧。首次受理先准入并计入 B/cache，
再持久化候选 intent；重放固定原合同，不因 Ri 乱序结清或 revision 推进而变化。
准入失败保留旧 R，恢复失败仅释放本次 B，最后一份 R 结清不能清空待完成候选。
重启库存覆盖所有 holder 的来源 lease、进程和 cgroup；已 settled 身份仍可被发现时
保留零额度防重认记录，空账户头随 SID 终态清理。每代 Abort/Release 按准确 capture/
operation 判断，只有终端删除检查全部 R。CaptureState lifecycle version 2 与资源
能力须配套，旧端不能部分接管集合。

`Runtime.Wait` 和 `Close` 仍结束普通运行资源及借用 storage 的使用期。
嵌入 SDK 的进程在生成本地 checkpoint 后还需保持存活，直至
`Runtime.WaitMemorySave` 完成；它也等待最后的捕获响应写完，避免内存立即保存完成时进程抢先退出。
CLI 适配器自动等待。`PrepareHolder` 完整拥有只读 FD、记录 writer、checkpoint GC pin、
RAM pin、目录 guard 和本地编码任务，不借用已关闭的 Runtime fetch client。
准备函数在成功或失败时均接管传入 FD；提交前回滚立即关闭 RAM 和服务，只有记录
writer 与 GC pin 可继续保留，直至 Abort 元数据持久化。

普通 capture 同步生成本地制品，可在完成后恢复同一 VM。内存 checkpoint 必须具备
holder，托管运行还需匹配的 host 退役许可。不支持的 host/controller 或无法满足
冻结载体预算时明确失败；提交前失败会回滚并恢复原运行，不转为普通同步捕获。

该行为缩短 pause 返回前的工作，不定义时延验收阈值，也不把返回视为内存已持久落盘。
后台写失败保留 RAM 并重试；已提交捕获不会因调用者断连而回滚。退役记录或资源确认
失败时，控制操作在清理预算内返回错误，已提交 holder 继续后台完成。未提交捕获的
回滚立即关闭临时内存 FD，即使元数据发布仍需重试。

正常收尾与 `RecoverMemoryRelease` 均须在 producer、读者及排队 SCM_RIGHTS 引用关闭后，
核对记录绑定的原 RAM pin inode 与 nonce，并取得排他锁。自动恢复还要求准确 producer 已退出、已有
稳定 writer 锁可独占。未提交的准备记录此时可以发布 Aborted，但不宣称运行已退役或
RAMReleased；普通执行所有权仍按既有流程清理。发布 RAMReleased 还须确认捕获已提交
且原运行已退役。已提交但运行退役尚未确认的捕获，仍由既有准确 fence 后的删除/Reset
流程处理。proof inode 缺失或被替换、
进程身份未知、记录损坏都不能放行；恢复及显式 discard 均不能新建替代 proof。
资源结算只消费已发布的 RAMReleased 事实。捕获记录（包括 Aborted 准备记录）和稳定
proof 锁保留到 BaseDir 终态删除，避免引用图 GC 删除尚待资源确认的证明。只有这些
小型元数据随捕获次数积累，不再引用的 payload、位图和载体文件仍正常回收。

RAMReleased 与 FileReady 是独立事实。已提交、已退役且 RAMReleased 但未 FileReady
表示内存快照丢失，不能制造 payload，也不借用主动 Discarded；恢复或发布该来源须
明确报错。完整文件发布后，producer 退出不改变其可用性，存量读者也可在未收到旧进程
确认时主动切换。降级前须完成上一轮保存，将本地描述发布为普通可移植快照；
旧 reader 不识别这一节点本地描述格式。

<a id="export"></a>

## `sandbox-ctl export`

在线 export 捕获不含内存的普通 E；`--disk NAME` 只捕获 `boot.disks[]` 中名称匹配的绑定数据盘。`root` 不隐式代表根盘。数据盘必须是支持的纯块/非 overlay 布局；未绑定盘位明确报错。

```bash
sandbox-ctl export --path-id a --output /artifacts/e --resume=true --json
sandbox-ctl export --path-id a --disk work --output /artifacts/disk --json
sandbox-ctl export --state-dir /var/lib/sandbox/a/checkpoint --run-id RUN_ID --output /artifacts/ended --json
```

默认 `mode=local`、`resume=false`。在线 export 成功后默认**退役整个源 Runtime**，包括使用
`--disk` 的单盘导出；需要继续源实例时设置 `--resume`。普通输出必须指定目录，不创建命名版本。
整机 `--json` 返回 `sandboxRef` 与 `removedRefs`；单盘即使不加 `--json`，也输出完整 DiskV1 JSON，
最多 1 MiB，通过结果文件定位返回，不放大普通控制帧。将结果传给其他命令前，参阅
[输出结构与引用报告](artifacts_zh.md#publication-report)。捕获超时使用整数秒。

ended export 只读打开精确的已结束运行，要求先释放 owner 锁；同时提供 `state-dir` 和 `run-id`，不接受在线定位、resume 或等待选项。它支持显式保留的普通与版本化 DIFF，不重启 VM、不调用 Reset，不创建版本，也不回退到模板或旧 checkpoint。完整 E 保留原盘表和空盘位；单盘仅读取所选盘及其依赖。

在线捕获复用 runtime 的存储、密钥和来源绑定。ended export 可显式提供 `--manifest-config` 与 `--ref-location`。在线 timeout 只限制客户端等待。冻结来源发布及镜像组装使用 [publish](artifacts_zh.md#assemble)。

<a id="capture-barrier"></a>

## Freeze sequence 与 failure recovery

所有 predictable preflight在 guest freeze 前完成:

```text
T0 output/manifest/local-crypto/ref/Bundle/merge/config/source preflight
   Close usage admission and break Gauge continuity before the resource barrier.
T1 enter MemoryController/Budget mutation barrier
T2 lock and lift/drain memory.high
T3 暂停 pinger，关闭新 exec/forward 准入。Guest 排空已放行会话，等待订阅者完成 quiesce；
   systemd 模式还须等 sandbox-quiesce.target。本轮准备完成后关闭 Guest MUX、排空
   mem_report、冻结应用并同步文件系统。Guest 确认已应答进程和相应连接存续到冻结点。
   Host 收到 quiesced 和 EOF 后收束剩余会话。
T4 pause CH, quiesce all block backends
T5 capture every data disk exactly once
T6 build C1 from immutable C0 + source binding + captured disk refs
T7 capture root once and emit Sandbox E
```

Export continues:

```text
T8 commit E last
T9 destroy, or --resume backend -> CH -> MUX/pinger/forward -> app -> barrier
```

Snapshot continues in the same T4 freeze:

```text
T8  CH /vm.snapshot -> config.json/state.json
T9  scan/capture memory self
T10 build S(snapshot.cfg.sandbox_ref=E, from_refs=memory parents)
T11 commit S last
T12 destroy, or --resume full recovery
```

Export固定不执行 drop_caches,不调用 `/vm.snapshot`,不读取 CH snapshot files或 memfd. Snapshot只读取一次 disks,不会先为 E捕获一次再走旧 disk path第二次.

Disk SnapshotView只在 backend quiesced时稳定. V1在整个 sink read窗口保持 VM paused;不能恢复 VM后继续读取 view.

Failure semantics:

- Data artifacts/E 可能成为 content-addressed orphan。回收属于 owning storage/retention policy；sandboxer 不保证自动、按完整图回收 local output 或 shared location。
- Root alias只在 E或S成功后提交.
- `--resume` success/failure按 backend -> CH -> MUX -> pinger/forward -> app -> resource barrier恢复.
- `attach` ACK不明确时host幂等重试一次;若仍不能重建MUX,该capture变为terminal failure,host在memory/memory.high guards仍持有时请求VMM shutdown,再以SIGTERM/SIGKILL有界兜底. 失败不会留下可接受新请求但guest仍冻结的VM.
- 默认destroy也等待CH退出;`/vmm.shutdown`失败或超时后使用SIGTERM/SIGKILL有界兜底,然后才释放lifecycle guards.
- C0、active diff和live lower graph保持不变.
- Local capture 使用 same-directory temp 并清理失败的 partial output；named-location publication 使用 [Local tarstream 与 crypto](artifacts_zh.md#artifact-publication) 的独立所有权检查与清理规则。

销毁模式的 snapshot/export 成功提交后，ctl 所有者必须先完成带长度前缀的响应写入，再发起 VMM shutdown；固定 sleep 不能充当响应交付屏障。仅最终响应写入受五秒上限约束，不为捕获本身增加 deadline。调用方已断开或不读取时，写入失败后仍继续正常销毁已提交的捕获；CLI 必须报告传输错误，不能根据文件存在推断成功。进程内的 `Response.AfterWrite` 不进入序列化协议，`ctl.Server` 在写完或写失败后调用它；直接调用 handler 的代码承担相同责任。该延续最多发起一次销毁，并保持 Budget 与 `memory.high` 生命周期屏障，直到现有有界 CH 退出流程完成。`--resume` 与捕获失败恢复行为不变。

<a id="disk-capture"></a>

## 共同冻结下的磁盘提交

Quiesce等待in-flight block request退出并阻止新request. 所有data/root views在同一quiesce窗口读取. Recovery顺序先恢复backend可服务状态,再恢复CH和guest连接,避免VM恢复后block request永久阻塞.

命名磁盘捕获先等待所有磁盘模板 `WaitReady`，再暂停 CH 并冻结后端。在同一冻结
屏障内，各盘排空已准入的 cache 写入，等待最终 `Materialized` 发布（包括初始
Sync/rename），然后登记指定 ID。所有磁盘成功后才生成无 payload 的 E，并提交操作
根：export 提交 E，snapshot 则在内存捕获后提交 S。前端准入冻结时，writer 和
materializer 仍可完成工作，避免排空与模板物化互相等待。

尝试根 Commit 之前失败，会删除已知由本次创建的版本，并沿用正常捕获恢复流程。
一旦尝试 Commit，结果就可能不确定：后续 Commit、Close、Resume 或响应错误都
保守保留磁盘版本，不将已有产物或运行基线回滚到历史根。捕获中断可能留下可见版本；
应列举并删除它们的精确身份，重试捕获时使用新 ID。仅客户端传输失败不能证明没有
产物或版本提交。

<a id="control-protocol"></a>

## `ctl.sock` protocol

socket 固定位于 `RunRoot/PathID/ctl.sock`；PathID 省略时等于 SandboxID。
PathID 是 host-side 定位参数，不进入以下 wire request：

Snapshot和export使用独立 request type:

```text
snapshot_request -> snapshot_done | error
export_request   -> export_done   | error
exec_request     -> exec_ack      | error
usage_request    -> usage_response | error
resource_stats_request -> resource_stats_response | error
checkpoint_snapshot_request -> snapshot_done | error
checkpoint_export_request   -> export_done | error
capture_state_request       -> capture_state_response | error
checkpoint_list_request_v2     -> checkpoint_list_chunk_v2* -> checkpoint_list_done_v2 | error
checkpoint_delete_request_v2   -> checkpoint_delete_done_v2 | error
```

较大的删除请求使用 `checkpoint_delete_stream_request_v2` 声明完整 JSON 字节数，
在收到 `checkpoint_delete_ready_v2` 后发送有界 `checkpoint_delete_chunk_v2` 帧及
`checkpoint_delete_commit_v2`。owner 收齐原始请求并收到显式提交帧后才执行删除。
每帧仍受 64 KiB 限制；完整 `retain` 图不会被拆成各自执行删除的子集。不完整输入
不产生删除效果，精确引用和来源输入在各批次之间保持固定。

命名捕获使用专用 checkpoint request type 和非空 `checkpoint_id`，复用既有捕获
response 及输出字段；不能仅给普通捕获请求添加字段来判断能力。不支持的 owner 返回
`code: "checkpoint_unsupported"`；客户端也识别旧服务端针对这两个捕获类型返回的
unknown-type 错误。两种情况都不会静默退回磁盘复制捕获。

托管捕获每次使用新的 `checkpoint_id`。在 `capture_state_query` 中携带该 ID
及精确的 `sandbox_id`、`instance_id`、`run_id`，并核对响应中回显的四项身份。
处理期间 `runtime_outcome` 为 `recovering`。清理完成且捕获门禁解除后，
`unchanged` 表示请求在下发 quiesce 前失败，`recovered` 表示已重新连接并恢复。
进入退出流程时返回 `terminating`。运行时仅在内存中保留最近一次操作的结果。
`unknown`、身份不匹配或旧端缺少结果时，均无法确认原机已恢复。
该查询跳过历史内存保存记录，不能据此判断 checkpoint 已提交或 RAM 已释放。

List chunk 的 `checkpoints` 最多携带 128 个精确 `{diff_id,id}` 或 `{memory_id,id}` 引用；最终帧包含
`checkpoint_count`，空列表的计数为零。未收到最终匹配计数就 EOF，属于列表不完整，
不能把已收前缀当成功结果。Delete request 的 `checkpoint_refs` 使用已固定的引用集合，
每批最多 128 项。清理转发另带 `checkpoint_owner` 并核对运行 owner token；此路由
不向显式离线管理授予所有权。部分进展后的重试仍使用同一组精确引用。

V2 Delete 必须携带 `checkpoint_sources` 与完整的额外 `retain` 来源集合，显式 `[]`
表示已知为空，省略/null 均拒绝。调用方保持外部来源登记保护，runtime 加入自身来源。
旧管理端的 unknown-type 是明确错误，不降级为部分成功。

唯一 reaper 在 `waitid(WEXITED|WNOWAIT)` 确认 VMM 退出后立即撤销 resource 的 live 观测,然后按既有顺序执行 usage 最后采样与 `cmd.Wait`. usage 关闭时也使用同一退出通知;不增加采样或改变停止/保存语义. 退出期间仅保留有效规格字段,不为已退出 VMM 返回新的宿主观测时间.

Export不是 `snapshot_request{memory:false}`. Request在 run process中执行,因此可以复用当前 lifecycle barrier、guest/MUX gate、CH API socket和live vhost SnapshotView.

Usage 只读取 owner 已有 `usage.Snapshot`/`usage.Record` 或已确认文件历史,
不采样、不保存、不获取 capture/CH mutation barrier. 只有其 response 采用
独立的 1 MiB JSON 上限, 普通 ctl framing 和上限不变.

Reader 拒绝缺失或无效的必填规格: CPU capacity 和 allocatable 必须为正,allocatable 不得超过 capacity;memory capacity/headroom 必须为正,headroom 不得超过 capacity. 这些校验不会拒绝合法的宿主零计数.

`resource_stats_request` 是独立的窄只读请求. cold/from/restore 共用的 runtime
返回本次运行最终生效的 capacity CPU、allocatable CPU、capacity memory 和
allocatable memory headroom, 包括 host override. Allocatable CPU 对应相对
调度规格 `cpu.weight`, 不是 fractional-core quota 或无条件性能保证.
Headroom 是 `resources.allocatable.memory`, 不是当前 Budget、Guest free
或节点 reservation. Reservation 仍以节点 controller 为权威, 本响应不猜测它.

有 live VMM 且已配置 cgroup 时, `memory.current` 和 `cpu.stat.usage_usec`
使用同一个已固定的 cgroup descriptor. 响应的 `memory_used`、`cpu_usage_usec`
以十进制字符串无损保留无符号整数, conductor HTTP adapter 将 CPU 表达为秒.
读取不纳入宿主 ctl 进程, 不重复加 Guest CPU, 不扣除 inactive file/balloon,
不把 VMM memory 截断到 Guest capacity. CPU 是当前统计来源的累计值,
来源重建可以重置; 生命周期累计仍由 native usage 负责.

响应携带 `sandbox_id`, 供 [ctl.ReadResourceStats](../pkg/ctl/resource_stats.go)
核对精确身份. 两个宿主 counter 分别保留有效性: 缺测省略, 合法零值保留.
时间戳必须与至少一个宿主 counter 一同存在; ctl reader 拒绝其他组合.
实际宿主读取提供 `timestamp_unix`; 只有规格、无 cgroup 或无 live VMM 时,
不伪造宿主观测和时间戳. 已配置 counter 无法读取或格式非法时明确失败.
存在但缺少 `usage_usec` 的 `cpu.stat` 属于格式非法, 包括空文件, 不作为缺测处理.
此读取没有 sampler、历史、Guest 请求、CH resize 或 controller mutation.
Static/dynamic control 共用同一读取路径, usage 和 telemetry 可以独立关闭.
既有 ctl connection context/deadline 限制客户端等待.

真实 memory-budget E2E 将重复 ctl 读取与已冻结 VMM 的实际 cgroup 文件对照,
检查 ctl 进程位于该 cgroup 之外, 并验证 usage 保持关闭、读取不修改资源控制.
冻结仅属于测试操作, 生产 reader 不冻结 VM.

Response 中不回显 secret。Remote Manifest upload 可以耗时较长。Local snapshot/live export 的 CLI `--timeout=0` 不给 ctl connection 设置 deadline；正数只限制该客户端的等待。两者都不是 wire request 中的服务端 deadline 字段。服务端 lifecycle context 仍控制支持取消的 I/O，CLI 超时不能证明没有 artifact 被 commit。离线镜像组装使用 `publish --from IMG --config CONFIG`。

<a id="sdk-validation"></a>

## Runtime SDK 生命周期验证

已准备的 [启动恢复用例](../test/e2e/cases/sandbox.launch-recovery.sh) 在 ACK 后阻断
精确且已观测的 Cache 请求，跨越原两秒窗口，注入半响应、SIGKILL 和连接拒绝，
恢复后核对同一 VM 及普通必要读取的完整字节。测试使用普通 Store/Cache，不依赖
服务排空或保留 listener。[cgroup 用例](../test/e2e/cases/sandbox.cgroup.sh) 在真实
primary restart 前后比较初始事实；[restore 用例](../test/e2e/cases/snapshot.restore.sh)
比较普通快照恢复前后的原 token/状态。[可选 SDK KVM 测试](../pkg/runtime/kvm_test.go)
覆盖 live runtime_ready、预热 capture/reattach 的拒绝及之后的正常初始 Launch。
新旧版本测试须记录实际 Host/init revision 和 Bundle 摘要；本地执行、正式受信 CI
及已发布制品生效是不同证据。

普通测试使用 `go test ./... -skip=^TestRace`；并发测试通过
[显式 race 用例选择器](../CONTRIBUTING.md#explicit-race-cases)执行已标记用例。
[`runtime_sdk_test.go`](../pkg/sandbox/runtime_sdk_test.go) 使用真实子进程和 Unix socket
验证资源所有权、base/launch 屏障、取消、并发 Close、保留的 Wait 结果、launch/stdio
失败、后续 artifact read 及磁盘 payload 边界。

[runtime_initial_launch_test.go](../pkg/sandbox/runtime_initial_launch_test.go)
将真实子进程停在 ACK 后跨越旧两秒窗口，丢弃 app_started，再由 Pong 完成同一次
Launch；同时覆盖旧 token、确定终止/协议错误和并发确认。Guest/Pinger 测试验证
一致快照及 EOF/Pause/Stop 屏障。这些是协议/子进程证据，不等于真实 Guest 内核
或受信 CI 验收。

[`runtime_app_start_test.go`](../pkg/sandbox/runtime_app_start_test.go) 验证 ACK 后的延迟
通知与 socket 期限相互独立，并覆盖应用启动预算、操作取消及失败 launch 的清理。
这些测试不启动 Guest kernel。
vhost binding 测试覆盖未绑定 IOERR、原子发布和在途分段请求；Guest socket 测试覆盖
基础 ping/shutdown，以及拒绝仅适用于工作负载的操作。

真实 VM 验收需要匹配且重新构建的 sandbox-init/runtime Bundle、patched Cloud
Hypervisor、kernel、root 权限、`/dev/kvm`、prepared binaries 和 E2E image。
执行 prepared owner cases：`sandbox.launch`、`sandbox.stdio`、`sandbox.disks`、
`sandbox.diff-template`、`sandbox.encrypted-diff`、`sandbox.memory-budget`、
`snapshot.capture`、`snapshot.restore`、`snapshot.restore-config`、`snapshot.disks`、
`snapshot.encrypted-diff`、`snapshot.read-recovery`。还需使用拆分 SDK 延迟 Launch：
基础 ping/stats 必须持续可用，全部磁盘必须一起绑定，Launch 前不得进行工作负载
mount、exec 和 capture。恢复由旧 Guest 实现生成的快照，以确认 restore 不依赖
cold hello。缺少 KVM 或 prepared product 前提表示未验证，不能记为成功。

显式启用的 [`TestKVMRuntimeLaunch`](../pkg/runtime/kvm_test.go) 启动真实 Guest，
在延迟 Launch 期间验证基础 ping/stats，拒绝基础阶段 exec，并在每次操作成功后
取消其 context，再检查 live owner。输入必须是设置 `launch.placeholder: true`
的本地配置，使用匹配且重新构建的启动 artifact；若启用网络，还须提供私有且已配置的 TAP：

```bash
SANDBOX_SDK_KVM_CONFIG=/path/to/private-placeholder.yaml \
SANDBOX_SDK_KVM_CH="$BIN/cloud-hypervisor" \
go test ./pkg/runtime -run '^TestKVMRuntimeLaunch$' -v -count=1 -timeout=3m
```

缺少这些环境输入时，测试会明确跳过；它不能替代上述 owner snapshot/restore、
disk 和 stdio 验收用例。

<a id="cold-validation"></a>

## Cold validation

普通 cold config至少验证:

- capacity/allocatable和resource mode一致;
- kernel/runtime为absolute unlocated file binding;
- network provider唯一且identity字段有provider;
- root/data topology合法,数据盘名称和顺序稳定，每个盘的挂载投影互不重叠;
- active diff/template/size组合可生成mountable filesystem;
- local/Manifest/Bundle ref与crypto policy一致;
- launch/files/init/plugin/metadata limits.

<a id="source-validation"></a>

## `run --from` 与 restore validation

两种模式都先严格解析 logical artifact 和 canonical config，再验证 host ownership。
`--from` 允许 persistent-workload override；restore 拒绝所有 cold-only 字段。
CLI 按所选模式，在 external lifecycle side effect 前检查 boot bindings、network
topology/provider、disk count/name/topology 和 active diff bindings。

Cold `--from` 使用目标 kernel/runtime 创建新 C0，同时保留 source 磁盘图。
所有冷启动路径（包括 `--replace-boot`）都使用有效的目标 kernel sidecar，缺失时对目标
raw kernel 完整哈希一次；runtime identity 取自目标 Bundle footer。内存恢复保留原始 C0，
不要求或检查外部 kernel，并选择 digest scheme 和 digest 与 C0 匹配的 runtime。
见 [kernel 身份契约](#runtime-sdk) 与 [PortableSandboxConfig](artifacts_zh.md#portable-config)。

<a id="cli-validation"></a>

## CLI mutual exclusion

- 普通 snapshot/export 必须提供 `--output`，不接受上传或创建 checkpoint 选项。
- checkpoint create 默认不含内存，只在 `snapshot=true` 时接受内存策略；所有 checkpoint create 都不接受 mode，实例格式由 `run --enable-checkpoint --checkpoint-mode=local|bundle` 选择。
- publish 仅接受冻结来源，`--output` 与 `--to-ref-location` 互斥；组装使用 `--from` 与 `--config`。
- 不适用的选项即使显式传入 false、空值或默认值，也会在 I/O 前拒绝。

- `run --from` 与 `--restore` 互斥.
- `run --replace-boot` 仅允许与`--from`一起使用，要求host config，并拒绝`--restore`.
- Snapshot没有memory toggle.
- `exec` 使用 `--` 分隔 Host flags 与 Guest 命令。`--proxy` 选择 remote mode，此时忽略 `--sandbox-id`、`--path-id` 和 `--run-root`；未指定它时，必须提供 `--sandbox-id` 或 `--path-id`。`--proxy-header` 要求 `--proxy`。

<a id="failures"></a>

## Failure contract

- Error包含field/entry/ref/disk index context,但不打印inline file/env value、customer key或plaintext digest.
- Local crypto错误保持protected presentation.
- ZIP/path traversal/symlink/regular-file checks fail closed.
- Remote I/O 接收 operation context；取消遵循 owning I/O implementation，并不表示已提交对象被回滚。
- Stream/fetcher/Bundle reader共享明确close owner,失败路径不泄漏fd/mmap/goroutine.
- Freeze后的任一failure必须恢复app、CH/backend/MUX/pinger/forward并释放resource locks;若MUX恢复已不可证明,必须在locks仍持有时终止CH并将capture gate置为terminal.
- Operation root 成功发布是 commit point；local output 随后更新 semantic alias，named location 没有 alias。Dependency orphan 不伪装成功。

<a id="read-recovery"></a>

## 同步源读取恢复

`sandboxer` 在 `fetch.Stream` 和 `sparse.Run` 之上唯一负责同步重试. 文件、Manifest Bundle、cache 和 Store 来源使用同一策略. `accelerator` 每次只执行一次业务读取并保留错误链; 后续调用可以从同一个已选来源恢复.

必需运行读取等待时保留原请求、buffer 和 inflight 所有权. 暂时失败不会完成 Guest 磁盘请求, 也不会填入缺失内存页. 必需读取不可恢复时, VM 所有者终止整个 CH 进程和沙箱, 并保留首个读取原因.

该行为覆盖冷启动, 包括 `run --from manifest://...`, 以及内存恢复和随后的磁盘、内存读取. 只读制品打开和元数据检查也使用同一 helper. 非法命令参数向调用者返回错误. 管理输入错误或可选预取失败不会通知运行 fatal.

不增加命令、重试次数参数或恢复模式. 操作由现有 context 或沙箱关闭结束. 来源停机可能延迟就绪、exec 或快照排空, 因为这些操作可能需要尚不可用的数据.

退避为内部固定策略: 从 10 ms 开始, 每次失败后翻倍, 上限 1 s; 每次实际等待均匀取该档位的 50% 到 100%. 等待观察操作 context. 不设置次数或累计时间耗尽后将挂起读取转为 Guest IOErr 的机制.

后端 socket/RPC deadline 仍只约束单次尝试. 后端内部取消或超时不会结束仍存活的操作. 已配置的健康策略保持独立; 读取恢复不屏蔽健康检查、不重启服务、不改选 endpoint. 每个 `ProcessStorage` 的 customer key 保持固定, 包括首次密钥解析错误.

`internal/readretry` 只返回终态原因, 不杀进程. 未标注访问错误保守重试. `accelerator/pkg/readerr` 提供最小的 `Retryable() bool` 标记和 `Unwrap`. 明确永久原因包括已验证的几何错误、完整帧结构错误、必需查找确认的不可变对象缺失, 以及已确认的内容、格式和认证失败. 自定义 decryptor 和传输失败保留实际原因, 不仅按操作名称分类.

每次尝试可以改写同一个 buffer, 但后续尝试重新读取整个请求范围, 不拼接部分响应. 并行后端读取在返回前 join 全部 worker; 派生取消不能遮蔽原始原因或随后发现的永久原因. 合法完整读取附带普通 EOF 时保留原合同. EOF 或 EAGAIN 的终态包装先于兼容和补零分支检查.

只读覆盖包括 location 来源验证、EROFS 构建前缀探测及合并父层的 sparse 元数据. 这些边界只重试单次来源读取, 不重放发布或捕获写入. Merge/seeker 适配层和 Ext4 校验保留终态错误, 即使失败尝试已填满请求 buffer. ZIP 元数据解析在本次解析中保留来源首个终态, 因为库内 helper 可能丢弃完整读取附带的错误. 制品格式探测遇到该原因立即结束; 来源数据缺失不能当作可选镜像配置缺省. 普通格式探测和可选配置缺省保留原行为.

进程惰性 Fetcher 初始化、引用 Bundle 解析和 Bundle Chunk 索引准备只缓存成功结果. 首次失败或取消后, 后续调用仍可尝试. 所有者关闭后, 初始化或资源发布不能使对象复活. Manifest 来源选定后, 数据读取失败仍局限于该来源.

健康路径的 retry helper 不分配 timer, 不启动 goroutine. 失败的同步读取持有一个复用 timer 及原有请求/buffer. 单次退避有上限, 但操作可以无限期保持挂起. 连接额度包含空闲、借出和拨号中的连接; 有界维护 worker 不随停机时长增长. 验证覆盖健康路径分配/时延对比和故障期资源检查，不构成独立性能认证。

后端 marker 契约仍由 [Accelerator 读取错误](https://github.com/kuasar-sandbox/accelerator/blob/main/docs/artifacts_zh.md#读取错误随机访问与恢复) 维护。

<a id="outage-diagnosis"></a>

### 持续源故障的运维诊断

[管理超时示例](../examples/timeouts-production.yaml) 不设置 lazy read 的整体重试
期限。先检查 operation context 是否仍存活，并关联后端诊断与 owner 取消/健康
事件。重试 helper 不保留可重试的单次错误：取消返回 context 原因，而非此前的
超时。单独报告的永久读取原因可用于定位 fatal read；仅凭取消不能推断源故障。挂起请求仍拥有 buffer 和 inflight；Guest 卡住或快照
排空受阻，不代表已补零或捕获成功。

1. 记录源/ref、时间范围、可用的后端错误及单独报告的永久原因，不输出客户密钥。
   从同一节点检查所选 cache/store listener、
   源站可达性、generation 读取列表和凭据。所选 cache 的数据失败不会自动绕过；
   不可变对象缺失、认证或完整性失败应与暂时传输故障区分。
2. 保留工件和密钥，修复原有源服务/访问，观察原请求完成及 Guest 进展。不要重放
   发布写入、删除父链或盲目重启共享 Store。
3. 若无法在运维 SLO 内恢复，停止新增准入，通过 runtime owner 支持的取消/停止
   路径终止；确认 CH 和 inflight 结束后才替换。捕获可能在排空时失败，失败的
   pause 不构成持久 checkpoint。
4. 仅从此前成功提交的完整工件在合格节点恢复，检查应用状态以及热工作集之外的
   读取。由 owner 清理失败运行资源；恢复核验前保留源工件和日志。这不能恢复
   未捕获的内存。

<a id="fatal-ownership"></a>

### Fatal 所有权与捕获

worker 在释放 inflight 所有权前报告必需读取 fatal; 后发生的 queue stop 不能遮蔽后端已经返回的永久原因. `ServeAndWait` 记录首因, 取消相关等待和 PostSpawn/握手工作, 然后直接杀死 CH. 现有唯一 `cmd.Wait` 负责回收和输出排空. worker 不同步等待自己的清理. Ready 提交和 fatal 登记共用一把锁, 已登记 fatal 会阻止新的 Ready 状态转换. 已提交 Ready 事件的通知在锁外交付; 通知回调阻塞不会延迟 fatal 取消或 CH 终止.

快照和 export 保留冻结、排空和一致性条件. 重试可以延长排空, 不减少 inflight 来通过冻结. 捕获在提交前和成功返回前检查操作是否结束; 无法满足捕获条件时失败. 队列停止先取消读取及快照 gate 等待, 再 join; 旧 worker 不能向替换后的 master memory table 写入. UFFD 队列投递也观察取消. 关闭仍先结束 reader, 再让 remove flusher 最终 drain, 最后回收资源.

<a id="read-recovery-validation"></a>

## 源读取恢复验证

回归覆盖 ring/completion 不变量、COW materialization、EOF/EAGAIN 包装、后端取消、仅成功初始化缓存、队列/冻结关闭, 以及真实内核 REMOVE/COPY 的页内容. owner E2E 进一步使用匹配的组件二进制、runtime image 和 native 依赖验证 CH/KVM 行为. 前置条件缺失代表缺少验证, 不代表测试通过. Pinger 回归将响应 EOF 严格安排在捕获开始等待已入场探测之后，验证健康检查失败仍被记录，并要求单独取得 quiesce 确认。反例覆盖 CONNECT EOF、取消、截断或无效响应，以及有界排空到期。读取恢复用例在失败时保留有界且隐藏密钥的运行时和错误日志尾部，以区分 quiesce 前的 ping 排空错误与 guest quiesce 失败。

<a id="performance"></a>

## Performance observations

关键指标:

- preflight latency;
- guest freeze ack latency;
- CH pause latency;
- disk/E emit time;
- CH memory snapshot与resident memory emit time;
- resume/reattach latency;
- Manifest stored/dedup chunks;
- UFFD fault latency和restore-ready latency.

Benchmark分别覆盖local tarstream/Bundle create、Bundle read、sparse merge和UFFD fault. 性能优化不能改变Hole/Zero/Data、commit order、identity verification或freeze safety.

<a id="related"></a>

## 相关文档

[Sandbox 配置参考](configuration_zh.md) | [Sandbox 与 Snapshot 制品](artifacts_zh.md) | [Guest 内存与按需恢复](memory_zh.md) | [块存储：设备、可写状态与 Checkpoint](block-storage_zh.md) | [资源控制与 Usage 计量](resources_zh.md) | [Guest ABI：启动、应用与 Host 协议](guest-abi_zh.md) | [VMM 集成与 Cloud Hypervisor 补丁](vmm_zh.md)

[组件入口](../README_zh.md) · [构建与补丁材料](../native-deps/README_zh.md)

<a id="checkpoint-layer-limit-errors"></a>

## Checkpoint 引用数超限错误

可移植内存 `from_refs` 和磁盘父引用列表有长度上限。超限错误包装 `layerlimit.ErrExceeded`，供 `errors.Is` 判断；错误文字仅用于诊断。ctl 错误码为 `checkpoint_layer_limit_exceeded`。若捕获生命周期另外证明错误发生于提交前拒绝，则使用 `checkpoint_layer_limit_exceeded_before_commit`，解码后同时保留超限与捕获拒绝类别。不通过匹配错误文字进行分类。

捕获 CLI 和离线 publish 对专用引用数超限错误返回退出码 **80**；若 ctl 结果同时证明提交前拒绝，则返回 **81**。宿主可据 81 终止尚未提交的退役 intent；仅有 80 不能证明回滚。既有已提交记录的恢复优先于这两个退出码。普通错误保持原退出状态。保留 checkpoint 名称的配额与引用列表上限是不同约束；本合同不改变捕获、合并或压平策略。运行时、CLI 与调用宿主须配套升级。
