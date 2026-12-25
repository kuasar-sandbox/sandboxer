[English](artifacts.md) | [简体中文](artifacts_zh.md)

# Sandbox 与 Snapshot 制品

本页以不可变状态对象为中心，定义可运行的 Sandbox E 与内存 Snapshot S：schema、源身份、
依赖图、离线构造、发布及保留状态清理。先阅读角色与载体模型，再选择组装、离线 reset 或发布。
下文各操作分别说明根提交点和失败时可能保留的状态。

运行中 VM 的捕获与冻结/恢复协调见 [Runtime](runtime_zh.md#capture-barrier)；单盘 checkpoint
持久化和管理见[块存储](block-storage_zh.md#checkpoints)；内存页捕获与恢复见[内存子系统](memory_zh.md)。
通用 tarstream、Manifest、Bundle 字节格式由 accelerator 定义，本页定义它们的 E/S 含义。

## 按任务阅读

| 任务 | 入口 | 需要保留的结果 |
| --- | --- | --- |
| 理解 E、S 和单盘描述 | [制品模型](#artifact-model)、[载体](#carriers) | E/S 根引用，或完整 DiskV1 描述 |
| 从镜像构造冷启动制品 | [Image-to-E 组装](#assemble) | `sandboxRef` |
| 捕获运行中的沙箱 | [Runtime 捕获](runtime_zh.md#capture-barrier)、[托管 checkpoint](block-storage_zh.md#checkpoints) | 捕获 JSON 及其输出/checkpoint 目录 |
| 从已结束实例的保留磁盘恢复 | [结束态导出](runtime_zh.md#export)、[离线 Reset](#offline-reset) | 导出的 E，或精确的 reset 操作 ID 及返回的 E |
| 发布 E/S 或单盘供其他主机使用 | [Publish](#publish)、[结果格式](#publication-report) | 最终根引用或 `disk`，以及所需存储/location 绑定 |
| 边接收边使用冻结状态 | [Live Publish](#live-publish) | ready 报告、服务路由和接收完成状态 |
| 检查根配置或归并父层 | [Info](#inspect)、[引用改写](#reference-rewriting) | 解析后的配置或新发布的根 |
| 清理保留状态 | [Checkpoint 清理](#checkpoint-history)、[磁盘回收](block-storage_zh.md#discard-and-reclamation) | 完整保留集合；发布结果本身不授予删除权限 |

`DiskV1` 描述一块完整数据盘，包含有序的不可变层图和逻辑容量，不包含 VM 内存或工作负载配置。
精确字段与绑定流程见[磁盘配置](configuration_zh.md#late-binding)。

<a id="artifact-model"></a>

## 制品模型

系统区分 4 个逻辑角色:

| Role | Suffix | Logical content | Purpose |
|---|---|---|---|
| Container image | `.image` when materialized | `EROFS + ZIP(config.json)` | 只读容器 rootfs 与 OCI image defaults |
| Disk overlay | `.overlay` | sparse block payload | 保存root/data disk可写层 |
| Sandbox E | `.sandbox` | root payload + strict ZIP | 可重复冷启动的完整 portable workload |
| Snapshot S | `.snapshot` | memory payload + strict ZIP | 恢复已运行进程和 VMM/guest memory state |

`E` 表示 runnable Sandbox artifact,`S` 表示 memory Snapshot. 两者职责不可互换:

| 输入 / 操作 | 结果 | 执行语义 |
| --- | --- | --- |
| 显式 `sandbox.yaml` + `run --config` | 在线 Runtime | 冷启动 |
| Sandbox E + `run --from` | 在线 Runtime | 使用可移植默认值冷启动 |
| Snapshot S + `run --restore` | 在线 Runtime | 恢复内存与执行状态；S 经 `sandbox_ref` 引用 E |
| 在线 export | E | 可冷启动的工作负载和磁盘状态 |
| Image-to-E 组装 | E | 不启动 VM |
| 内存 snapshot | E + S | S 是操作根 |

不存在以下模型:

- 不存在 `snapshot --memory=false`.
- 不存在 zero-size memory Snapshot.
- 不存在 `run --restore` 的 cold-boot 分支.
- `snapshot.cfg` 不保存 disk graph、launch、mounts、files 或 init.
- cold boot 不包装成 restore.

<a id="carriers"></a>

### 逻辑角色与物理 carrier

逻辑内容与物理 carrier 正交. 同一个 `.image`、`.overlay`、`.sandbox` 或 `.snapshot` logical source 可以由以下 carrier 承载:

| Carrier | Reference | Notes |
|---|---|---|
| Local tarstream | `file://<basename>@digest:<digest>` 或 `@hmac:<digest>` | sparse map 由 tarstream envelope 权威声明 |
| Manifest | `manifest://<key>` | chunk/Manifest encryption 和 verification 由 manifest config 控制 |
| Manifest Bundle | `file://<bundle>@manifest:<key>` | 一个 ZIP64 Bundle 可承载 root 及完整依赖 Manifest graph |

Local 模式物化的内容寻址文件名为 `<digest>.<role>`,其中immutable root carrier使用`.image`,`.overlay`只表示单独物化的可写disk layer. 当前root writable top已经是Sandbox E的payload,不会再复制为`.overlay`. Provisioned container image输入仍可使用`.erofs`等显式basename. `<sid>.sandbox` 和 `<sid>.snapshot` 是成功 commit 后更新的语义 symlink. Bundle 模式下语义 symlink 指向承载 root Manifest 的 `<key>.bundle`. Alias 的 SID 必须是单一安全 path component;commit 使用临时 symlink + atomic rename,并拒绝覆盖已有 regular file 或 directory. 这些是节点本地 output 语义;named ref-location 使用 [本地与命名位置的 tarstream 加密](#artifact-publication) 的独立 shared-location commit protocol,不创建 alias.

Block backend、restore 和 publisher 先打开 carrier,再按逻辑角色解析内容. 外层 ZIP magic 只说明 carrier 是 Bundle,不说明 logical role.

通用 carrier 字节格式由 [Accelerator 文件工件](https://github.com/kuasar-sandbox/accelerator/blob/main/docs/artifacts_zh.md) 定义。本文的 Host 生命周期负责 E/S 逻辑 schema 和发布规则；[Guest ABI](guest-abi_zh.md) 负责 Host/Guest 协调。

### Snapshot runtime 声明

读取器通过 Accelerator 公共 parser 接受 Snapshot S 引用末尾的可选
`@runtime:<basename>:digest:<64 位小写十六进制摘要>`。没有声明的旧引用仍然合法；
存在但格式错误的声明必须报错。Bundle 和 tarstream 只是保存格式，遵守相同规则。

发布或移动同一 S 时，返回的 `snapshotRef` 保留声明。选择其 E 或其他磁盘成员时不
继承声明。`snapshot.cfg` 中的父层引用及 Bundle 物理依赖使用不带声明的基础引用，
因此从带声明的 S 再次捕获不会改变父层内容 key、引入额外层或新增读取链路。
实际恢复仍使用被捕获的 portable config 校验 runtime。

新的内存捕获从本次不可变 `PortableConfig.Boot.Runtime` 提取 basename 和内容摘要。
Runtime 文件名没有 `.bundle` 后缀要求，`sandbox-runtime.erofs`、
`sandbox-runtime.bundle-26.11.0.B002`、`runtime` 等已有名称均可使用。可选声明自身
具有有界 UTF-8 basename 语法；如果合法历史 C0 的名称无法用该语法表示（例如含控制
字符或字面量 `@runtime`），捕获仍在 E 中保留原始 identity，并生成不带声明的 S
引用。调度元数据的表达限制不会阻止内存捕获，也不会放松 runtime 格式与 digest 校验。
传入的快照声明格式错误时仍然报错。

能够表示时，在父进程提交内容记录中的 capture 投影前写入声明，因此回复丢失或后续后台
保存都不会把它换成宿主当前默认 runtime。直接再导出没有声明的旧 source 不推测补齐声明。
不新增 runtime 存储列、数据读取链路或声明与制品内容的重复校验器。部署生产端前，
必须先交付支持新引用的 Accelerator、Sandboxer 和 Orchestrator 读取器；旧读取器
不属于新标注输出的支持组合。

<a id="platform-boundary"></a>

## 责任边界

`sandboxer` 提供完整 E/S 能力,但不决定 orchestrator 的 durable API. 上层的推荐映射是:

```text
memory=true  -> kind=snapshot, ref=<Snapshot S>
memory=false -> kind=sandbox,  ref=<Sandbox E>
```

普通数据面不得把 Sandbox E 当成可自动唤醒的内存状态. 从 E 启动是显式 cold `Connect` 语义.

<a id="assemble"></a>

## Image-to-Sandbox-E assembly

使用 `publish --from` 直接从冻结镜像组装 E，无需启动 VM：

```bash
sandbox-ctl publish --from ./flattened.img --config sandbox.yaml --output /artifacts --json
# 或 --to-ref-location archive=file:///srv/artifacts；省略目录目标时发布到 Store。
```

组装要求显式配置；使用统一共享目录 publisher 或 Store，不创建完整中间 .sandbox。输出没有语义 alias，也不接受在线运行定位、resume、checkpoint 或 memory 选项。

输入必须是 flattened `EROFS + ZIP(config.json)`,不能是已包装 `.sandbox`. 流程:

```text
open carrier -> validate flattened image -> retain config.json bytes
load explicit config -> apply image defaults -> build direct-EROFS C1
rebuild EROFS + ZIP(config.json,sandbox.runtime.cfg)
emit local/Manifest/Bundle E -> commit E root
```

它不创建 VM、不需要 freeze,但仍执行 portable identity、limits、carrier admission和output atomicity检查。CLI 是 package API 的薄包装：

```text
OpenFlattenedImage
  -> PrepareSandboxEConfig
  -> AssembleSandboxE (logical sparse.Source)
  -> caller-selected direct publisher
```

`AssembleSandboxE` 不创建完整中间 `.sandbox`。它借用调用者持有的
`FlattenedImage`，保留 payload 的 Hole/Zero/Data map 和 byte-for-byte `config.json`，
只追加 canonical `sandbox.runtime.cfg`。context cancellation 可中断 open、config
ref canonicalization、image validation 和后续 sink consumption。malformed image、JSON
或 portable config 在发布 root ref 前 fail closed。嵌入式多任务进程不得通过修改全局
`MANIFEST_KEY` 切换租户；它应以 `NewProcessStorageWithCustomerKey` 传入 task-scoped
resolver。`ProcessStorage` 至多求值一次并为其拥有的 fetch、ingest 与 local codec 固定
同一个 customer key。

<a id="offline-reset"></a>

### 当前磁盘保留与离线 Reset

受管理的父对象通过 `RuntimeSpec.CurrentRun`（或 `RunOptions.CurrentRun` /
`restore.Options.CurrentRun`）显式启用当前磁盘保留，提供 `SandboxID`、唯一父对象
`InstanceID` 和精确的 `RunID`。必须使用匹配的 SandboxID；保留状态与 checkpoint 后端选择相互独立。
CLI 提供相同合同：

```bash
sandbox-ctl run --config sandbox.yaml --sandbox-id demo --enable-checkpoint \
  --retain-instance INSTANCE_ID --run-id RUN_ID --base-root /var/lib/sandbox
# 隔离并释放这一精确 runner 后：
sandbox-ctl reset --checkpoint-dir /var/lib/sandbox/demo/checkpoint \
  --sandbox-id demo --instance-id INSTANCE_ID --run-id RUN_ID \
  --operation-id RESET_OPERATION_ID --json
```

共享的冷启动/image/E 与内存恢复路径在向 Guest 暴露可写磁盘前，保存规范 portable
C0、完整根盘/具名数据盘图、DIFF 身份和容量、父对象/运行绑定、目录身份及必要的
不可变依赖。描述位于父对象的 checkpoint 目录中，脱离 RunDir 存活；每轮运行均
更新，包括复用同一组 DIFF 的情况。本地物化 lower 和 Bundle 载体保留其不可变
身份，同文件系统收集优先使用硬链接。Close 和失败清理可以释放原临时路径。
未设置 `CurrentRun` 的调用方保持原有临时数据语义。

普通后端使用新版本本地描述记录实际文件、已初始化的物理身份、容量及父层，不伪造 DiffID/BaseID；冷启动、恢复和 BindDisk 都更新该绑定。nil CurrentRun 继续使用临时语义。退出后可执行 `export --state-dir DIR --run-id ID --output OUT`；该路径先取得既有 owner 锁再重读精确 run，只读导出，不调用 Reset 或创建版本。下面的 Reset 仍要求版本化后端。

`artifact.ProcessStorage.ResetCurrentDisks` 是唯一离线实现，CLI 只是薄适配层。
它取得目录所有权，校验精确父对象/运行及完整盘集/依赖，并打开已有且初始化完成
的 DIFF。它不会创建缺失盘、等待已退出的初始化器，或回退到模板、旧运行和用户
checkpoint。同一持久操作 ID 为每盘固定一个版本并生成不含内存的标准 E。
它不启动 VM，不消费用户 checkpoint，历史版本保持不变。调用方仅在成功后将
返回的 `sandbox_ref` 提交为 E-only 来源；SDK 不持有父对象生命周期数据库。

CLI 退出码 75 表示操作中断或结果投递丢失，必须以同一持久操作 ID 重开，不可记为
明确失败；包括已处理的 SIGTERM/SIGINT。普通校验失败返回 1，参数错误返回 2。

调用方必须持久保存操作 ID，并从接纳开始直至最终提交或明确失败，持续隔离所有
生命周期/来源写者，包括进程重启期间。目录锁覆盖每次 SDK 调用，不能替代两次
重试之间的持久生命周期隔离。`CurrentCheckpoint` 不是通用的写入代次计数器。
重复同一操作会校验其绑定描述和部分版本后续作，不能仅凭文件或版本存在判定
成功。操作记录、部分版本、E 输出及依赖始终归父对象所有，由父对象完整删除
回收。选择性 checkpoint 清理保留当前依赖和 active DIFF，同时仍校验请求保留
的历史版本。沿用现有 Guest FLUSH/capture 合同，不新增宿主断电持久性保证。

在线版本回收也必须在启动成功后保留原 ResumeSource。共享 SDK 的
`ProcessStorage.CheckpointVersions` 复用清理的完整元数据遍历，返回该来源及
`Retain` 捕获所需的精确本地 `DiffID`/版本集合。调用方在来源变更隔离下查询，
并从删除候选排除全部返回项；遍历失败不会返回部分集合。

<a id="inspect"></a>

## `sandbox-ctl info`

```text
sandbox-ctl info [--json] [--manifest-config manifest.yaml] <artifact>
```

- 对 E 输出 `sandbox.runtime.cfg`.
- 对 S 的默认输出是原始、精简的 `snapshot.cfg`,其中至少有 `sandbox_ref`.
- 对 S 的 `--json` 输出保留现有机器调用方需要的 resolved view: `Version`、`SandboxRef`、memory `FromRefs` 来自 S,`Resources`、`Boot`、`Launch` 和 `Metadata` 只从 S 引用的 E 派生. 该 view 不会写回 S,也不是第二套 snapshot provenance.
- 对 malformed、ambiguous 或既不是 E 也不是 S 的 logical root fail closed.

Local crypto、Manifest、Bundle、selector 和 named ref-location 与 run/publish 使用相同 opener.

<a id="publish"></a>

## `sandbox-ctl publish`

```bash
# Publish to Manifest store.
sandbox-ctl publish --manifest-config manifest.yaml ./s1.snapshot

# Publish to a trusted named file location.
sandbox-ctl publish \
  --manifest-config manifest.yaml \
  --to-ref-location release=file:///srv/sandbox-artifacts \
  --ref-location source=file:///srv/source \
  ./s1.sandbox
```

匿名目录使用 `publish --output DIR`，其公开引用与报告保持 basename。它与 named location 共用直接写入、Close 后重开验证协议：在最终内容路径上 O_EXCL 创建；并发遇到既有文件时有界等待并验证。失败时，只清理独立确认未完成且仍由本调用拥有的文件；完整文件和无法确认完整性的文件均保留。没有目标 link/rename/语义 alias，也没有完整 payload 或内存载体暂存；已提交依赖可在后续失败后保留，不承诺 fsync 级图原子性。新生成来源可预读以确定身份，Store 发布不会额外做 tarstream 身份扫描。

`publish --mode local|bundle`（默认 `local`）仅选择本次新生成 payload 的文件载体：`local` 使用 tarstream，`bundle` 使用 Manifest Bundle。复制、搬运和仅修改元数据或引用时，沿用每个来源的实际载体；从 E 提取既有磁盘 payload 同样继承其载体，去除 E 封装或改变制品角色不等于生成新 payload；E 与 S 独立判断，因此支持四种格式组合。命名整机终态捕获将整组磁盘及可选内存交给 [Checkpoint Holder](checkpoint-holder_zh.md)；单盘及纯磁盘 resume 捕获仍同步固定版本。捕获不接受 `mode`。新建 E/S 描述使用 local，内存历史使用共享的版本化 DIFF。发布为新物化的 payload 选择载体，已有文件载体仍保留原格式。写入 Manifest Store 始终直接生成 Manifest/Chunks，不增加 tarstream 或 Bundle 暂存。SDK 对应 `Publisher.WithMode` 和 `PublishDiskRequest.Mode`。

内存检查点的小型描述和页映射不决定输出格式。版本化 DIFF、Holder 仍在提供的冻结内存、过滤后的历史和新组合的数据流使用本次发布模式。直接复用已有完整内存文件时继承该文件的载体，即使描述文件的格式不同。工作集和历史分别选择格式。本地内存下层仍占一个引用位置，并保留脏页并集。自动合并生成新的数据流。显式合并目标仅在直接提供可复用的完整数据时继承其载体。

<a id="reference-rewriting"></a>

### 引用改写与整链归并

`publish` 接受本地路径、located tarstream ref、Bundle selector 和 `manifest://`
根，按 Sandbox E 或 Snapshot S 校验逻辑内容。`PublishSource` 也支持已经组装好的
Snapshot，并保留调用方的 source 所有权。

```text
sandbox-ctl publish [原有存储/location 参数]
  [--replace-ref OLD=NEW ...]
  [--reduce-ref A=X | A | any ...]
  [--skip-verify-ref=false|true] [--json] [--quiet]
  SOURCE
```

`upload-snapshot` 共用同一实现。一对一替换保留有序层位置。输入为 Snapshot 时，
匹配范围包括当前 E 内部的磁盘引用：发布 E 后将新 ref 写入 `sandbox_ref`，最后
发布 S。每个原始引用位置只应用一次规则。

每条替换规则独占 OLD 和 NEW 两个引用，规则间的源、目标集合必须互不相交。
重复规则、共享源或目标、首尾相接和循环替换均属于重叠。替换规则与归并规则的
作用范围也必须互不相交：归并范围包含原始 top、全部 lower 和显式目标，自动
归并同样遵守此约束。`--reduce-ref=any` 单独于替换规则使用。引用和设备均独立
的操作可以在同一次调用中执行。

规范化引用端点的重叠在参数阶段拒绝；链内部重叠依据原始 S/E 元数据判定，发生
在读取替换内容、等价性验证和输出写入之前。`--skip-verify-ref` 的两种取值采用
完全相同的规则合法性检查。

归并选择链的 top。`A=X` 验证 X 代表完整 `[A, lowers...]` 视图，再安装 X 并清空
lower 列表；`A` 自动生成该结果；`any` 自动归并当前内存及每个设备的完整显式链。
根盘的 self top 使用源 E ref 选择，生成的 payload 保留在新 E 内，配置继续使用
`self`。源 S ref 选择其内嵌 memory，原顶层执行状态随新 memory 保留。EROFS 与
可写 upper 保持独立设备，各数据盘分别处理。

显式内存归并目标可以是快照或裸内存流。目标总长度与所需内存容量相同时，优先使用载体的
角色和内容边界，包括 Live Holder 的元数据。若 memory、image 或 overlay 的全部字节都
属于内存，内容中可以包含任意 ZIP。
缺少类型信息时，读取器检查 ZIP 尾部和有大小上限的目录，按快照条目及顺序识别。
即使使用 `--skip-verify-ref`，快照也必须能打开且实际内存容量匹配。裸流沿用原文件格式。

执行计划先解析来源上下文、检查配置/角色/容量、确认所有显式匹配，并验证请求的
替换，随后写入依赖。默认验证优先采用可信且范围一致的 payload commitment，必要时
流式比较尺寸、Hole/Present 布局和有效字节。显式 Zero 与存储的零字节等价；Hole
保留向下透传语义。`sandbox_ref` 验证还比较非引用配置和各设备有效视图。不同加密
派生域产生的 Manifest key 可以对应相同逻辑内容。

`--skip-verify-ref` 将内容等价确认交给调用方；新输入身份、认证、schema 及适用的
容量检查继续执行。已确认的单 ref 替换或整链目标可以修复不可访问的旧引用。自动
归并实际读取源层以生成结果。未匹配的 selector 与矛盾规则在创建输出前返回错误。

```bash
sandbox-ctl publish --replace-ref "$OLD_BASE=$NEW_BASE" "$SNAPSHOT_REF"
sandbox-ctl publish --reduce-ref "$TOP_REF=$MERGED_REF" "$ROOT_REF"
sandbox-ctl publish --reduce-ref=any \
  --to-ref-location archive=file:///srv/artifacts "$SNAPSHOT_REF"
```

located 输出直接使用可复用载体身份。尚无身份的 Manifest 或组合 source 先流式
计算身份，再以固定 source/codec 重读并直接写最终内容寻址路径。payload 使用有界
工作缓冲，内存仅保留有界 tail 与格式元数据。依赖完成后发布新根；已有目标完整
校验，错误保持旧根有效，source 的关闭错误仍返回给调用方。最终文件 writer 的关闭错误
可按 [named-location 合同](#named-output)通过重开完整验收恢复。输出绑定独立于输入
Bundle 的临时解析上下文。

<a id="publication-report"></a>

### 发布结果报告

操作决定结果 schema。把指定字段传给下一步；外层 JSON 对象本身不是 E/S 引用或 DiskV1 描述。

| 操作 | 成功 stdout | 如何消费 |
| --- | --- | --- |
| `export --json` | `sandboxRef`、`removedRefs: []` | 将 E 传给 `run --from` 或 `publish` |
| `snapshot --json` | `snapshotRef`、配对的 `sandboxRef`、`removedRefs: []` | 将 S 传给 `run --restore`；单独使用 E 会从捕获的磁盘/配置冷启动 |
| 整机 `checkpoint create --json` | 对应捕获字段加 `checkpointId` | 保留 checkpoint 目录，发布或重新打开选定根 |
| `export --disk NAME` | 裸 DiskV1 JSON，无论是否指定 `--json` | 保存到本地输出载体旁，将文件名传给 `disk bind --disk-spec` 或 `publish` |
| `checkpoint create --disk NAME --json` | `checkpointId` 和 `source` | 将 `source` 中的托管 `.disk-checkpoint` 路径传给 `publish` |
| 普通 E/S `publish --json` | 下文定义的发布报告 | 保存 `sandboxRef` 或 `snapshotRef`，单独处理引用集合 |
| 单盘 `publish` | `{disk, refs, diskRefs, removedRefs}` JSON，无论是否指定 `--json` | 提取 `disk`；不能直接把外层报告交给 `disk bind` |
| E/S `publish --live --json` | 一条 ready 报告，增加 `live` 和可选 `liveRefs` | 提供对应的接收端路由，保持服务直到接收完成 |
| 单盘 `publish --live` | 磁盘发布外层报告加 `live` 和可选 `liveRefs`，始终为 JSON | 提取 `disk`、提供接收端路由，分别跟踪绑定完成和接收完成 |

本地捕获使用不带 `refs` 的 `CaptureReport`，固定输出空 `removedRefs`。
它与省略 `removedRefs` 的发布 `refs:false` 结果属于不同 schema。
例如本地 E 捕获为 `{"sandboxRef":"file://<digest>.sandbox@digest:<digest>","removedRefs":[]}`；
尖括号内容用于说明，不能作为真实身份使用。自动化应指定 `--json`；普通 E/S 捕获的人类可读输出
包含标签与耗时行，并非裸根引用。

消费只有文件名的 E/S 结果时，保留其身份后缀，通过独立参数传入源目录。
例如已把返回的 `sandboxRef` 保存到变量 `E` 后：

```bash
sandbox-ctl publish --source-dir /srv/sandbox-captures \
  --manifest-config /etc/sandbox/manifest.yaml --json "$E"
```

含 `@location:NAME` 的引用要求每个消费端提供 `--ref-location NAME=file:///absolute/path`；
`manifest://` 依赖要求对应的 Manifest 存储与 customer key。只复制根引用字符串不会复制依赖。
托管 checkpoint 根还依赖本地版本/holder 记录，完成可移植发布后才可独立于这些本地记录使用。

普通 E/S 的 `publish --json` 与 `upload-snapshot --json` 别名在发布和验证完成，且 publisher
与 storage 资源关闭成功后，输出且只输出一个成功 JSON 对象。最终文件 writer 的迟发关闭错误
在文件发布内部恢复；命令层的这些资源关闭错误仍使命令失败。进度保留在 stderr；
`--quiet` 仅抑制进度，不改变结果。
普通 E/S 发布未指定 `--json` 时，stdout 只输出最终根引用和换行。输出写入失败仍是命令失败。

Sandbox E：

```json
{"refs":true,"sandboxRef":"manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sandboxRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":[]}
```

Snapshot S：

```json
{"refs":true,"snapshotRef":"manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","snapshotRefs":["manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],"sandboxRef":"manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sandboxRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":[]}
```

`refs:true` 提供全部适用角色的完整引用集合。`sandboxRefs` 包含最终 E 以及根盘、
数据盘的所有不可变层，包括已接入的 Workspace；`snapshotRefs` 包含最终 S 及其内存
父层。上例没有保留父层。数组有序、唯一且包含对应主引用，表达集合而非恢复层序。
Snapshot 的 `sandboxRef` 是最终 S 实际引用的 E，包括复用的 E 或实际选中 Bundle 的
selector。例如，最终 located Bundle 中的 E 为
`file://<carrier>.bundle@manifest:<E-key>@location:<name>`；从远端选中的 E 仍为
`manifest://<E-key>`。不同 carrier、location 或身份域中相同的内容 key 本身不代表
同一个引用。完整报告必须包含 `removedRefs`，空差集使用 `[]`，不能为 `null`。
完整性描述已知元数据，不表示重新验证所有保留制品此刻均可访问。

`refs:false` 只保留本角色必需的根引用，省略 `snapshotRefs`、`sandboxRefs`、
`diskRefs` 和 `removedRefs`，即使空或 null 的 `removedRefs` 也不允许。缺失数组
不代表依赖为空或差集为空。解码器只对缺少 `refs` 且精确符合旧 S/E 报告形状的输入
按旧规则校验，再归一为 `refs:false` 并丢弃旧差集。显式 false 不能进入该兼容分支。
null／错误类型的 `refs`、重复或未知字段、角色不匹配及尾随输出仍然报错。

`publish --disk NAME --json SOURCE` 返回 `disk: DiskV1` 和 `refs`、`diskRefs`、`removedRefs`，包括匿名 `--output` 目标。Disk refs 保留 basename 与身份；加载描述时以描述文件所在目录解析，仅用于内部打开，不回写公开结果。完整图已发布时无需 Store 连接或创建目录。对 S 选盘仅读取配置和所选盘，不读取内存或其他盘 payload。

普通 export 的单盘输出是裸 DiskV1，最多 1 MiB；publish 单盘输出是带报告的 envelope。需要 bind 时提取 `disk` 字段并将描述保存到输出目录。E/S 匿名报告使用 `DecodeDirectoryPublishReport` 验证；远端/token 校验保持原有域约束。

`removedRefs` 是本次操作已有解析边界内，原拓扑减去最终保留拓扑的差集，包含退出拓扑的
真实绑定的 named location / Manifest Store 来源。所有无 location 本地 file（包括 Bundle selector）、checkpoint ID 和未知绑定均不进入差集。原配置字段和原生 lower 列表在修改前记录；最终采用、
复用且未写入对象的引用同样属于新拓扑，仍被其他设备或输出链使用的引用不会误报。
普通发布、替换、三种归并形式、portable 快路径、memo 复用和 Bundle exact 传输均采用
同一套单次操作记账，重复调用 publisher 不继承上次旧引用。历史 S 作为内存层、历史 E
作为磁盘层时保持既有的仅 payload 用途。`self` 属于 E，不是单独引用。未改变的不透明
分支沿用已知边界，不扫描后代。

启用 `--skip-verify-ref` 后，被替换的旧引用无论可读还是缺失，均按叶子处理；报告不会
为了发现退出引用而打开旧 E 或其后代。未选中且载体未知的 Bundle lookup alias 不计入
已知旧引用集合，不能将它当作 Manifest Store 对象报告。显式原生配置
`(base=A, base_from_refs=[B,C])` 仍已知 A/B/C 三个引用，显式 `--reduce-ref A=X`
快路径也必须计入。默认验证模式可复用等价性证明已经解析的原配置。两种模式下，报告均
不增加对象扫描、payload 读取、摘要计算或临时 payload 文件，只保存有界引用/绑定元数据。
身份、认证、schema、容量检查和替换/归并范围互斥规则不变；自动归并仍读取构造结果所需数据。

所有公开的无 location 文件引用都只有 basename，保留既有 `@digest`、`@hmac` 或
`@manifest` 身份后缀。绝对/相对目录、挂载路径和 traversal 不会输出；报告不补造
location，也不补算缺失身份。已具名 location 引用保留合法表示。先使用完整内部来源上下文
比较，再投影为 basename，最后对公开引用排序、去重。调用方在外部提供 checkpoint 目录。
JSON 不增加 path、context、identifier 或字段映射对象，成功结果绝不嵌入诊断 stderr。

报告不删除对象，也不授予删除权限。一个 Bundle selector 退出拓扑不代表整个物理 Bundle
已无人使用；其他 checkpoint、保留版本或 sandbox 仍可能引用它。源保留和垃圾回收仍由
原有职责方负责。

库保留 `PublishResult.Role`/`Ref`、配对 `SandboxRef`、带完整作用域的引用集合及
已知差集，通过 `result.Report()` 生成安全的公开 `PublishReport`。
`ProcessStorage.PublishDisk(ctx, PublishDiskRequest)` 返回最终 DiskV1 及报告元数据，`Report()` 生成公开磁盘报告。仅发布镜像的
`PublishSource(ctx, RoleImage, source)` 调用不变。对于已组装 Snapshot，调用方传入已知
的最终 E：

```go
result, err := publisher.PublishSource(ctx, artifact.RoleSnapshot, source, cfg.SandboxRef)
```

该不透明创建路径使用调用方提供的 role 和最终 E，不扫描已组装 source，也不打开
其中已经发布的依赖。如请求其 S/E 报告，则返回 `refs:false`，省略全部集合及
`removedRefs`。已组装 source 的所有权仍归调用方。

```bash
sandbox-ctl publish --json --quiet --to-ref-location release=file:///srv/sandbox-artifacts ./s1.snapshot
```

<a id="live-publish"></a>

## Live Publish

Live Publish 从已经冻结的 E、S、DiskV1 或 checkpoint 交付引用。接收端取得必要元数据后即可按需读取，
同时在后台接收所选图中全部可达 Live 层。接收复用普通 capture sink 与完成语义，不新增 fsync、持久化屏障、
payload 预扫描或完成后的整层重读。来源必须已经冻结；`publish --live` 本身不捕获运行中的沙箱。

```sh
sandbox-ctl publish --live=dry-run --json SOURCE
sandbox-ctl publish --live=uds:/run/sandbox/live.sock --json SOURCE
sandbox-ctl publish --live=tcp:127.0.0.1:19090 --json SOURCE
sandbox-ctl publish --disk data --live=fd:3 --json SOURCE
sandbox-ctl run --from "$E" --enable-checkpoint \
  --live-from uds:/run/sandbox/live.sock
sandbox-ctl run --restore "$S" --enable-checkpoint \
  --live-from uds:/run/sandbox/live.sock --live-from U=tcp:node-c:19090
```

`SOURCE` 可以是已有 E/S 引用或路径、冻结 DiskV1 的 `*.json` 文件，或托管 `.disk-checkpoint` 路径。
仅从 E/S 选择具名数据盘时使用 `--disk NAME`；独立磁盘描述已经确定了盘。
只有文件名的来源引用还须通过 `--source-dir` 指定真实捕获目录。
`--live=dry-run` 仅输出计划报告并退出，不启动服务；报告中的 Live 引用此时还不能供接收端打开。

run 示例中的 `E` 取自 ready 报告的 `sandboxRef`，`S` 取自 `snapshotRef`。
按[独立使用流程](runtime_zh.md#standalone-workflow)提供普通 run/restore 所需的 kernel、runtime、
customer key 和宿主配置；两端使用相同 customer key 认证。
调用方读取一条完整 ready 行即可继续；等待发布进程退出会等到服务生命周期结束。JSON 明确输出 `live`，
为 true 时提供精确、排序后的 `liveRefs` 服务清单。无需服务时立即退出。日志和默认受保护 UDS 地址写入 stderr。
裸 `--live` 不消耗后面的 SOURCE，显式值使用 `--live=...`。Live 不接受目录目标或输出载体 `--mode`，普通发布保持原行为。

`live://` 标识冻结代次，不包含端点。可选的 `@source:T` 选择接收端路由，未限定子引用继承父上下文。
默认和具名 `--live-from` 支持 UDS、TCP、已连接 FD。重复名称、不同 FD 编号实际指向同一 socket 都会被拒绝。
resolver 不试探其他来源。精确匹配的完整本地绑定或有效本机 holder 可在原发布者离线后满足打开请求。
`ProcessStorage.RequiredLiveSources` 查询已知引用所需的来源，不连接外部端点、不创建接收任务；
仅能在线读取的根在实际打开后可能揭示更多来源。

冷启动和恢复均使用 `run --enable-checkpoint`。新检查点的 E/S 描述使用 local tarstream，
加密遵循 `crypto.local`，磁盘与内存数据使用版本化 DIFF。`checkpoint create` 拒绝 `--mode`。
交付时用 `publish --mode` 选择新生成文件的格式。

自动 Live 接收及后续 BindDisk 默认使用 local。需要直接接收为 Bundle 时，在同一检查点目录、
来源绑定和密钥域下预启动 `holder --mode bundle`。默认启动的实例会复用正在接收的 provider
或已完成的文件，无需重复下载或转码。

已弃用的 `run --checkpoint-mode=local|bundle` 与 SDK `CheckpointMode` 仍要求启用 checkpoint，
每个实例提示一次。即使旧参数为 `bundle`，新 E/S 描述也改用 local，并遵循本地加密策略。
旧参数只影响自动 Live 接收和 BindDisk。新检查点启动 Holder 时无需指定格式。
旧进程仍可传 `holder --checkpoint-mode`，用于 Live 接收及旧非版本化内存的编码，包括整机检查点
中的旧内存成员。版本化成员沿用 DIFF。仅 Live 来源接受 `holder --mode`。
Live 同时使用新旧参数时必须同值，冲突会在接管 FD、创建对象及访问网络前报错。

run 进程退出后，独立 Holder 进程继续完成保留的 Live 任务。各层独立切换到本地，新读不等旧读排空。
全部所选 Live 闭包接收完成后才能断开原发布者；Store、location 和 runtime 仍遵循原有外部依赖可用性合同。

<a id="unified-holder"></a>

### 独立 Holder 与内容 SDK

前台 `sandbox-ctl holder` 独立于 run、restore 和 BindDisk 本地化内容。
两种来源模式互斥：一个 Live endpoint 加固定完整的同源 `--live-ref` 清单，或一份
继承的冻结 memfd。启动后不向该进程扩展对象集合。

```bash
# 传入发布报告 liveRefs 中的每一项。
mapfile -t refs < <(python3 -c 'import json; print("\n".join(json.load(open("publication.json"))["liveRefs"]))')
args=()
for ref in "${refs[@]}"; do args+=(--live-ref "$ref"); done
sandbox-ctl holder --checkpoint-dir /var/lib/sandbox/demo/checkpoint \
  --live-from uds:/run/sandbox/live.sock "${args[@]}" \
  --manifest-config manifest.yaml --mode bundle --json

# 启动器已显式把一份只读冻结来源继承为 FD 3。
sandbox-ctl holder --checkpoint-dir /var/lib/sandbox/demo/checkpoint \
  --mem-from 3 --mem-ref "$MEM_ID" --manifest-config manifest.yaml --json
```

读取首个完整 ready JSON 行后即可启动消费者；Holder 继续在前台运行。相同 BaseDir
和 Live 根的 run/restore 可以不传上游参数，直接复用已记录来源；使用实际来源目录
和同一 customer key。ready 表示固定对象集合已提交、provider 可连接，不表示所有
payload 已完成或旧 VMM 已清理。全部对象已在本地时，返回 `complete=true`、
`pending=0`、`provider=null`，不创建 listener。

| 参数 | 合同 |
| --- | --- |
| `--checkpoint-dir` | 必需的规范化受保护目录，沿用既有路径和 GC 校验 |
| `--live-from [NAME=]ENDPOINT` | Live 模式恰好一个 UDS、TCP 或已连接 `fd:N` 上游 |
| `--live-ref REF` | 固定同源清单；完全相同引用去重，约束冲突报错 |
| `--mem-from N`、`--mem-ref MEM_ID` | 恰好一份继承 FD，N ≥ 3，以及一个精确的已提交冻结描述 |
| `--mode local\|bundle` | 仅用于 Live 接收。默认 local，优先复用有效 provider 和已完成内容。 |
| `--checkpoint-mode local\|bundle` | 已弃用，保留用于旧进程的交接。 |
| `--manifest-config FILE` | 既有存储、customer key 和 Secret Plugin 配置 |
| `--resource-ctl`、`--resource-id H`、`--resource-from R` | 受管 memfd 参数组，必须全部给出或全部省略；Live 禁止使用 |
| `--json` | stdout 一行 ready，stderr 输出诊断 |

FD 输入必须在消费协议字节前具备完整清单。只有根引用的
`run --live-from fd:N` 会被拒绝，应改用发布报告预启动 Holder。一条已连接字节流
只继承给一个 Holder。可重新拨号的 UDS/TCP 来源允许后来为缺失对象创建另一个固定
Holder。SDK 启动器通过 `artifact.LiveOptions.Refs` 或 `sandbox.LaunchSpec.LiveRefs`
接收完整清单，已知批次不拆成每次 Open 一个进程。ready 输出丢失时，先核对精确
记录与进程身份，再决定后续动作。自动创建不覆盖删除墓碑。启动器传入内部
`--automatic` 标记，复用已完成对象和有效 provider，并在写者竞争后重新计算缺失批次。
直接调用 Live Holder 可以在取得写锁后显式重建已完全删除的对象；memfd 身份不能复用。
独立 FD 来源别名使用独立绑定 ID。向子进程交出 FD 前，校验已知根/磁盘引用是否齐全，
并按内核 socket 身份拒绝重复连接。

SDK 启动器会把 `NewProcessStorageWithLocalAccess` 实际生效的本地加密策略传给
Holder，即使它覆盖了 `crypto.local`，或没有 Manifest 配置。
标准 `crypto.TarStreamCodec` 须与存储使用同一把 customer key。
自定义进程内 codec、nil codec 实现及密钥不匹配，会在冻结内存捕获或已连接 FD
交接前被拒绝，不会静默退回明文。密钥仍只通过密封的继承配置 FD 传递。

直接调用 `ProcessStorage.NewLiveOwner` 时，还须根据调用方已知的根和磁盘引用设置
`LiveOptions.RequiredRefs`。`Refs` 是同次发布报告给出的完整清单，
`RequiredRefs` 是独立已知的引用集合，用来在消费已连接 FD 前发现清单缺项。
这两个字段都不会要求 Holder 从连接中探查更多对象。

例如，解析发布报告的 `liveRefs` 并构造匹配的接收端输入后，传入已知的 Host 配置和 E/S 根引用：

```go
owner, err := storage.NewLiveOwner(ctx, artifact.LiveOptions{
    Directory:        checkpointDir,
    Owner:            sandboxID,
    EnableCheckpoint: true,
    Inputs:           inputs,
    Files:            files,
    Refs:             liveRefs,
    RequiredRefs:     artifact.KnownLiveRefs(hostCfg, rootRef),
})
```

以上变量均由调用方提供：`liveRefs` 来自该次发布报告，`inputs` 和 `files`
描述接收端本地路由，`rootRef` 是将要打开的 E 或 S 引用。清单、已知引用和路由须使用
相同的来源别名。`KnownLiveRefs` 收集 Host 根盘、overlay 和数据盘的 base、父层及
diff-template 引用，不会打开 E/S 制品来探查依赖。使用 FD 的已知 Live 引用必须包含在清单内，
并保留已知的 digest 约束。调用返回前保持借用文件打开，使用 `owner` 前先处理 `err`。

启动器会保留每个已连接 socket 的身份占用，直到对应 Holder 子进程退出。
关闭 SDK owner 句柄不代表可以把同一 socket 或其重复 FD 交给另一个 Holder。

`sandbox.Run`、Runtime launch 和 `restore.Run` 会自动向预检传入已知配置；
调用方仍须通过 `LiveRefs` 提供同次发布的完整清单。FD 清单缺项属于预检错误；
应补齐发布报告，或预先显式启动 Holder。

元数据发布遇到临时错误时，保留已准备好的来源；在 owner/删除闸门内确认元数据相同
后跳过重写。成功保存后，本地打开失败不重复转储。每个已完成对象分别等待自身 I/O
排空并释放写锁和文件占用，不等待同批其他对象接收完成。旧版已完成 Live 对象与新
Holder 记录共存时，仍可读取和回收。

消费者使用 `holder.Open`、`Source.ReadAt` 和 `Close`，每个对象一条 abstract UDS
连接：`@kuasar.holder.<128-bit-instance-ID>`。服务端检查 peer UID，SDK 对照受保护的
provider 核对 PID、boot ID 和 start time。双方须有相同宿主 network namespace 和
进程身份视图。内容协议不传递来源 FD、reader token、RAM pin 或预算操作；普通
本地制品和引用图保护仍保护已打开内容。

Wire version 1 使用最多 64 KiB 的 JSON 头，前缀为 little-endian u32 长度。
SOURCE 与 LAYOUT 一次性绑定元数据。布局页含 u64 逻辑起点、u16 数量（最多 1024），
随后为 u8 kind/u64 length 游程。READ 只携带 id/offset/length，最多 256 KiB；
DATA 在 JSON 头中标识请求，后接原始二进制正文。每连接最多 16 个在途读取。
来源 I/O 在帧发送锁外执行，帧不交叉。取消后不再写调用方 buffer，由 SDK 排空自己
持有的响应 buffer。请求号不复用，Close 等待在途活动退出。

权威完成提交先于 SOURCE 通知。SDK 切换普通本地 reader，并排空旧读取。EOF 或通知
丢失只允许重读一次完成状态，不轮询、不重连上游、不重启 Holder，也不重拉缺失的
已提交文件。来源有效时重试暂时保存失败；输出提交重试不重复编码。一项永久失败的
Live 对象不取消另一有效慢对象。内部 DELETE 遵守[完整 keep graph](#checkpoint-history)，
拒绝活动读者，先提交 deleting 再取消；等待对象 I/O 时不持全局发布锁。

### 服务生命周期

监听器在完整 ready 行输出后开始接收连接。以下超时使用 `30s`、`5m` 等 Go duration 写法，
默认均为 `0`（禁用）；应为接收端完成预期传输留出时间。

| 选项 | 作用范围与结束条件 |
| --- | --- |
| `--max-sessions`（默认 `10`） | 同时经过认证的会话上限，必须为正数 |
| `--timeout` | ready 后的准入窗口；到期停止接收新会话，已有会话继续到结束 |
| `--session-timeout` | 每个会话从认证完成时开始计时的期限 |
| `--init-timeout` | 首次成功认证的期限；到期仍无成功认证时返回错误 |
| `--idle-timeout` | 至少成功建立过一个会话后，无活动会话持续此时间便退出 |

`fd:N` 服务一个已经连接的流式 socket，只接受这组选项中的 `--session-timeout`。
Dry-run 不接受这些服务控制选项。采用默认超时时，接收端完成后 UDS/TCP 发布进程仍可能继续运行，
由 owner 在不再需要服务时结束它。应在进程运行期间读取 ready 行，避免用等待进程退出的命令替换获取结果。

### SDK 绑定与接收进度

SDK `Runtime.BindDiskWithFiles` 与 `ctl.BindDiskWithFiles` 接受 context、`BindDiskRequest` 和借入的 `[]*os.File`。
`live_from` 每项可指定 `source`、可信 `binding_id`，并在 `endpoint` 和 `fd_index` 中恰选一项。
endpoint 只允许 UDS/TCP；索引必须不重复且覆盖 FD 数组。需要重试时保存 `ctl.NewBindAttemptID()` 生成的 `attempt_id`
及 `expected_run_id`。取消后，若私有接收端已同步清理完成，可用原有两个 ID 直接重试并创建新的接收端。
若对账已确认该尝试不存在，或清理转入后台，本次运行会阻止旧请求重放。确认不存在后，请换用新的尝试 ID。
复用已挂载的磁盘时，显式指定的容量必须与现有磁盘一致，动态槽也遵守这一规则。
Done 表示拓扑已提交，后台接收可能仍在进行。已有绑定可复用，或用替换连接重新认证，
不会另建接收器或 writer。网络准备不占用 capture gate。

`LiveOwner.Status` 提供每层的来源、绑定、阶段、字节数、时间点、尝试次数和最近错误。写盘失败时，网络仍可用的前台读继续工作，
ENOSPC 重试有次数上限。失败层保持未完成状态。缺少证明或记录中的载体缺失会明确报错，不扫描文件收养，也不自动重拉修补。
checkpoint 清理遵循 reader pin，只删除自身接收目录中已记录且不再保留的 Live 载体。

<a id="portable-config"></a>

## PortableSandboxConfig

唯一 portable 文件名是:

```go
const SandboxRuntimeConfigName = "sandbox.runtime.cfg"
```

同一 canonical bytes 写入:

```text
<run_dir>/sandbox.runtime.cfg
.sandbox trailing ZIP/sandbox.runtime.cfg
```

以下示例使用 portable schema V1：

```yaml
version: 1
resources:
  capacity: { cpu: 2, memory: 2GiB }
  allocatable: { cpu: 1.5, memory: 1536MiB }
network:
  enabled: true
  interface: eth0
boot:
  kernel: file://vmlinux@digest:<digest>
  runtime: file://sandbox-runtime.bundle@digest:<digest>
  cmdline: "console=hvc0"
  root:
    base: file://root.erofs@digest:<digest>
    overlay:
      base: self
      base_from_refs:
        - file://parent.overlay@digest:<digest>
  disks:
    - name: data
      base: file://data.overlay@digest:<digest>
launch:
  exec: /usr/bin/app
  args: [serve]
  env: { MODE: production }
  restart: never
mounts:
  - { target: /data, type: disk, source: data }
files:
  - { path: /etc/app/config, content: "portable" }
init:
  - { exec: /bin/sh, args: ["-c", "prepare-data"] }
metadata: { workload.kind: api }
```

Reader 接受 portable 版本 1 和 2。上述普通字段投影为版本 1；包含磁盘扩展时选择版本 2：

| 版本 2 字段 | 在捕获制品中的含义 |
|---|---|
| `boot.disks[].slot` | 预留设备拓扑；省略 `size` 时采用绑定磁盘的容量，显式 `size` 固定容量 |
| `boot.disks[].binding` | 捕获时介质的 `id`、`size_bytes`、`source_id`；未绑定槽位没有该字段 |
| `boot.disks[].pure_block` | 数据盘图使用纯块层 |
| `mounts[].subpath` | 数据盘内的子目录投影 |
| `boot.disk_capabilities` | 记录 `disk_slot_v1`、`disk_mount_projection_v1` 和可选的 `vhost_capacity_change` 能力 |

非空 `subpath`、槽位、binding、`pure_block: true` 或任意 `disk_capabilities` 对象
均要求版本 2；将这些内容编码为版本 1 会被拒绝。版本 2 保持同样的 portable/Host
边界及大小限制。未绑定槽位没有介质图，已绑定槽位记录实际容量和身份。
声明、容量与挂载规则见[磁盘配置及绑定](configuration_zh.md#late-binding)。

内存 restore 按拓扑检查捕获时记录的能力：槽位要求 `disk_slot_v1`，子目录投影或
同一磁盘的多个挂载要求 `disk_mount_projection_v1`。缺少必要能力记录会失败。
`vhost_capacity_change` 记录容量通知能力，不作为 restore 准入要求。
冷启动自行协商 Guest 能力，因此离线生成的 E 不必包含捕获时的能力证明。
上述版本规则属于 `sandbox.runtime.cfg`；下文的 checkpoint 元数据有独立版本。

Portable 内容包括:

- `resources.capacity` 和 workload 默认 `resources.allocatable`;
- `network.enabled/interface` topology fact;
- kernel/runtime basename + content identity;
- boot cmdline;
- root/data immutable graph,以及 data disk name/order/mount topology;
- persistent launch/plugin/mounts/files/init/metadata.

`launch.systemd` 保存冷启动策略；旧 E 缺少此字段按 `off` 解释。Launch/plugin
环境保持原有普通持久配置，不引入 PATH 默认来源标记或第二套来源协议。

Portable 内容排除:

- cgroup path/fd/controller、overhead/watermark/startup、`resources.diff_cow` 策略与 `resources.network` QoS;
- TAP/TapFD provider、helper、socket以及 IP/MAC/hostname;
- CH binary、run-root/base-root、active diff path;
- manifest/customer key、crypto secret、access token、ref-location host path;
- restore prefetch、host protocol timeout;
- stdio/forward endpoint;
- `ephemeral_files` 和 `launch.ephemeral_env`.

快照的 CH 配置仍可能包含捕获时的网络 limiter。Restore 按当前 Host 的
[网络策略](configuration_zh.md#network-qos)在本次运行配置中替换或删除它；
它不属于 portable 策略。

Local immutable ref 必须是 basename + identity,例如:

```text
file://vmlinux@digest:<digest>
file://sandbox-runtime.bundle@digest:<digest>
file://<digest>.image@digest:<digest>
file://<digest>.overlay@hmac:<digest>
file://<digest>.overlay@digest:<digest>
```

目标 host 通过实际 path、source directory 或 named ref-location 解析磁盘引用。启动组件策略取决于启动方式：

- 所有冷启动都使用目标 host 选定的 kernel/runtime。有效的 `<configured-kernel-path>.sha256` sidecar 提供 kernel identity；sidecar 缺失时，在 CH 启动前对原始 kernel 完整计算一次 hash。runtime Bundle 提供其声明的 footer identity。
- 冷启动 `run --from` 与 SDK 的 `RunSource.Apply` 路径使用目标身份和实际 runtime cmdline 派生新的 C0，同时保留来源 workload、磁盘图与 ancestry。省略 `boot.cmdline` 时继承 E 的额外参数；显式字符串替换它们，空字符串清除它们。新 C0 与后续导出制品保留选定参数，不与源值累加。源 E 不变；其旧 boot identity 不约束新冷启动。
- 内存 restore 保持原 C0，并恢复捕获的 kernel；不要求、打开或 hash 外部 kernel，也不读取 kernel sidecar。外部 runtime 必须按 **digest scheme 和 digest** 匹配 C0；序列化的 basename 只是查找提示，配置的文件可以改名。

源 E 冷启动的身份重投影要求保留 `RunSource.Apply` 返回的原始 `LaunchSpec`；
手工重建公开字段不能重建内部来源凭据。没有该凭据而手工提供的 `PortableConfig`
仍须匹配目标 kernel 的完整 canonical ref，以及 runtime 的内容身份。
源码见 [runtime_sdk.go](../pkg/sandbox/runtime_sdk.go)。

内存 restore 先检查显式 host path。预检失败（包括文件缺失、不可读、格式损坏或身份不匹配）后，至多在该配置路径的词法目录内尝试原 runtime basename，不跟随符号链接来选择目录。非法引用与取消不触发回退。全部允许的候选失败时，只有全为缺失或身份不匹配才返回 `ErrRuntimeIncompatible`；损坏元数据和 I/O 错误仍是错误，不是兼容性结论。不会额外查找 Snapshot S 所在目录、扫描其他目录或下载 runtime。既有引用编码和制品 schema 不变。runtime footer 检查验证 envelope 和声明身份，不扫描 EROFS payload；carrier metadata 与配置的内容验证保持各自检查。源码见 [source_identity.go](../pkg/sandbox/source_identity.go)、[runtime.go](../pkg/restore/runtime.go) 和 [runtime binding 策略](runtime_zh.md#restore)。

<a id="encoding-limits"></a>

## Strict encoding 与 limits

Portable config 使用 deterministic YAML marshal 和 strict known-fields parse。Artifact reader 拒绝 unknown field、unknown version、duplicate key、YAML alias/merge key、多 document、非法 ref 和 non-canonical bytes。单独 schema parser 可以接受有效但非 canonical 的 YAML；`sandboxfile.Open` 在重新 marshal 后检查字节相等。

Portable 配置限制（版本 1 和 2）：

| Item | Limit |
|---|---:|
| Raw/decoded portable config | 1 MiB |
| `files` count | 256 |
| One inline file content | 256 KiB |
| Total inline file content | 1 MiB |
| Environment entries | 512 |
| Mounts | 128 |
| Init commands | 64 |
| Plugins | 64 |
| Metadata entries | 256 |
| Scalar bytes | 64 KiB |
| Refs per layer chain | 64 |
| Total artifact refs | 256 |
| Data disks | 8 |

上述限制同时生效：strict YAML 的 64 KiB scalar-byte 限制也约束 inline `content`；独立的 256 KiB 单文件上限不覆盖它。

`<run_dir>/sandbox.runtime.cfg` 用 same-directory temp、0600、file fsync、no-replace rename 和 directory fsync 写入。同一 lifecycle 只允许 write once；已有任何 final path 都会失败，即使 bytes 相同也不能重复写入。源码见 [portable.go](../pkg/config/portable.go)。

<a id="source-binding"></a>

## C0、C1 与 source binding

`C0` 是一次 run lifecycle 的 immutable portable baseline:

```text
explicit cold config + persistent fields + canonical identities
  - host-only - ephemeral = C0

E.sandbox.runtime.cfg + allowed persistent overrides
  + target kernel/runtime identities - ephemeral = new C0 for run --from

E.sandbox.runtime.cfg non-boot defaults + allowed persistent overrides
  + complete replacement boot - ephemeral = a new explicit-cold C0

S.sandbox_ref -> E.sandbox.runtime.cfg = unchanged C0 for run --restore
  (allowed restore host bindings apply only to the runtime configuration)
```

`C0` 在完整 launch 输入已知后、工作负载消费前写入 run directory，之后字节不变。基础 Runtime 不生成不完整的占位 C0。 Live runtime 另持有不序列化的 `RunSourceBinding`:

- current `self` 对应的 source E/root artifact;
- root payload 与 optional image config;
- resolved local path/source directory;
- Bundle reader/fetcher/source refs;
- named ref locations;
- host-only disk bindings和当前 active diff.

Memory restore另持有 `MemorySourceBinding`,其中 Snapshot S identity 与 `from_refs` 只管理 memory provenance.

`C1 = Export(C0, disks at T)` 只写入新 E. `export --resume` 和 `snapshot --resume` 不修改 C0、active diff、lower graph 或 memory parent. 因此同一 VM 可以产生 `E1@T1` 和 `E2@T2`,同时继续使用原 C0 + writable diffs.

<a id="disk-provenance"></a>

## `self` 与 disk provenance

普通 Portable graph 必须恰好出现一次保留值 `self`,且只能位于:

```text
boot.root.base
boot.root.overlay.base
```

Data disk 和所有 `base_from_refs` 禁止 `self`. 三种合法 root 关系:

```yaml
# Direct EROFS Sandbox E.
root:
  base: self
  overlay: {}

# E payload is the ext4 upper top.
root:
  base: file://root.erofs@digest:<digest>
  overlay:
    base: self
    base_from_refs: []

# Single-disk ext4.
root:
  base: self
  base_from_refs: []
```

`run --from` 通过 source binding 把 `self` 绑定到当前 E payload。为新 C0 选择目标 kernel/runtime 身份时保留这份磁盘 ancestry。Export C1 先把 C0 的旧 `self` 物化为原 source ref,再把新 root payload 位置设为 `self`;这避免 E digest 自引用循环.

`run --from --replace-boot` 不建立 source binding. 来源 E 在读取 non-boot defaults 后即不再参与 run；新的 root active writable layer 经普通 explicit-cold projection 占据唯一 `self`. 后续 export/snapshot 因此不会把来源 E 当作 disk parent 或 dependency.

父 `.sandbox` 出现在 disk-ref 字段时只提供 `Payload`:

- ext4 upper/lower 或 data disk:忽略其 `sandbox.runtime.cfg` 和 `config.json`.
- root EROFS base:block backend 仍只消费 Payload;host 可以读取 optional `config.json` 作为 image defaults,但绝不采用父 E 的 portable config.

当前 E 必须显式列出它真正依赖的 lower/data refs. Publisher 不因扩展名 `.sandbox` 而递归父 E 的 config graph.

Local merge 分两类:

- Disk merge只作用于 E 的 sparse disk layers.
- Memory merge只作用于 S 的 memory layers.

三态 sparse 语义保持 `Hole`、`Zero`、`Data`. Hole 只来自 authoritative metadata;不得扫描 zero bytes 发明 Hole.

<a id="sandbox-format"></a>

## `.sandbox` logical format

接受三种 layout。普通 payload 布局要求恰好一个 `self`；本地磁盘 Checkpoint 布局要求零个。

Live ext4/sparse root export:

```text
[root sparse payload]
[ZIP:
  sandbox.runtime.cfg
]
```

Top-level Sandbox E direct EROFS layout:

```text
[EROFS payload]
[ZIP:
  config.json
  sandbox.runtime.cfg
]
```

本地磁盘 Checkpoint 布局（没有根盘 payload）：

```text
[ZIP:
  checkpoint.json
  sandbox.runtime.cfg
]
```

`checkpoint.json` 是 canonical JSON，包含 `version`、`checkpoint_id`、可选的
`generation`、`root: {diff_id}` 和 `disks: [{name,diff_id}, ...]`。
Reader 接受元数据版本 1、2、3。整机终态捕获写版本 3，必须包含稳定 generation 和 holder 组 ID；同步捕获在 portable config 包含槽位时写版本 2，否则写版本 1。
数据盘列表按名称与全部 portable 数据盘精确对应，包括未绑定槽位。名称和非空 DiffID
在图中必须唯一；未绑定槽位的 `diff_id` 为空，根盘及所有已绑定数据盘必须有 DiffID。
捕获 ID 为 1–128 字节 UTF-8，不能包含控制字符；DiffID 为 1–128 个 ASCII 字母、
数字、连字符或下划线。

新捕获生成一次稳定的 `generation`，值为 32 个小写十六进制字符。普通 reader 接受
没有该字段的旧捕获；Live Publish 要求本地 checkpoint payload 具有稳定冻结身份。
此布局不允许主机路径、第二份磁盘图、容量字段、`config.json` 或数据 payload。
runtime config 只保留不可变图；reader 根据外层布局选择零 self 解析器。
DIFF 从真实本地 carrier（包括所选 Bundle 成员）所在目录解析。发布会转换为普通单 self E。

Image-to-Sandbox-E assembly定位原 `EROFS + ZIP(config.json)` 的 archive base,原样保留 EROFS prefix 和经过校验的 `config.json` bytes,然后重建一个 canonical two-entry ZIP. `ZIP(config.json) + ZIP(sandbox.runtime.cfg)` 是非法 double ZIP.

Reader 从 ZIP structure 推导 `[0, archiveBase)` payload,不信任第二个 `payload_size`. Strict ZIP contract:

- EOCD 必须位于 logical EOF且 comment 为空;
- 拒绝 ZIP64 和 multi-disk ZIP;
- exact entry set只能是 `{sandbox.runtime.cfg}`、`{config.json,sandbox.runtime.cfg}` 或 `{checkpoint.json,sandbox.runtime.cfg}`;
- duplicate、unknown、directory、path traversal entry 均拒绝;
- method固定 Store;
- fixed order/time/metadata;
- entry size有界;
- CRC、local header、central header必须一致;
- malformed/truncated input在 VM side effect 前失败.

Opened root 提供以下 view；实际类型还包含解析后的配置和 archive boundary 等字段：

```go
type Root struct {
    FullStream    fetch.Stream
    Payload       fetch.Stream
    ImageConfig   []byte
    RuntimeConfig []byte
    Checkpoint    *Checkpoint
}
```

`Payload` 是保留 sparse `RunAt`/`ReadAt` 的 section view. Shared close owner保证 FullStream/Payload/Root 任一 close 最终只释放 carrier 一次. Vhost 只能看到普通 Payload，不能看到 ZIP tail。Checkpoint root 另外提供已解析的 `Checkpoint` 元数据；通用 payload 读取会拒绝此布局，要求先显式物化版本。

Live Disk SnapshotView 是 upper-only sparse delta,ext4 superblock offset 可以是 Hole,所以不能要求每个 live payload独立通过 ext4 magic. Reader 校验 logical size、graph/self 关系和最终 composition. Direct EROFS payload则严格校验 EROFS logical size/magic.

<a id="snapshot-format"></a>

## `.snapshot` logical format

普通可移植 Snapshot S 的布局：

```text
[memory sparse payload]
[ZIP:
  config.json
  state.json
  snapshot.cfg
  memory.dirty  # optional
]
```

V1 `snapshot.cfg` 完整 schema只有:

```yaml
version: 1
executor: kvm
sandbox_ref: file://<digest>.sandbox@digest:<digest>
from_refs:
  - file://<parent>.snapshot@digest:<digest>
```

可选的 `executor` 将 S 和内存父层绑定到 `kvm` 或 `gvisor`。仅缺失字段时按 `kvm` 处理。KVM 写入端继续省略该字段，重编码保留显式绑定，包括显式的 `kvm`。旧版严格读取器会拒绝两个显式值，写入前应先升级读取端。KVM 恢复在打开关联 E 前拒绝 gVisor 执行状态。

`sandbox_ref` 指向同一 freeze point 生成的 E. `from_refs` 是 top-to-bottom memory parent chain. S 不重复 capacity、runtime、root/data graph、launch、mounts、files、init 或 metadata.

Snapshot ZIP 与 config 同样 strict、bounded、canonical。`config.json` 和 `state.json` 各限 16 MiB，`snapshot.cfg` 限 1 MiB，`from_refs` 最多 64 项。源码见 [snapshotfile.go](../pkg/snapshotfile/snapshotfile.go) 和 [snapshot/config.go](../pkg/snapshot/config.go)。旧 disk-schema input 返回 `unsupported snapshot format/version`,不 dual-read、不 migration、不 cold fallback.

<a id="memory-checkpoint-descriptor"></a>

### 节点本地 Checkpoint 内存描述

命名本地快速捕获使用严格格式：零长度内存前缀，随后依次为 `config.json`、
`state.json`、`snapshot.cfg` 和 `memory.checkpoint.json`。描述版本 2 只保存版本和
MEM_ID。精确的 `.holder/<sha256(MEM_ID)>.json` 内容记录持有不可变逻辑容量、内容标识的
M/D/R 位图、角色、有序内部父层、工作集选择、捕获身份及已提交 S/E 对。外部
`from_refs` 后缀仍在 `snapshot.cfg` 中。ID 不复用，reader 不扫描并猜测最新或唯一匹配。

M/D/R 位图使用独立的既有 image carrier，不挤入有界 ZIP。普通脏页视图 Data=M∩D，
工作集视图 Data=M；Zero=R\M，其余是 Hole，M 优先。D\M 不能当作 Zero。
provider 改变不改变内容身份，也不在 S 中复制可变元数据。必要记录缺失或不一致
必须报错，不能视为空内存层。

同一个 RecordStore 在短元数据锁下发布 provider、完成证据、错误、自有暂存路径和
单调删除事实。更新核对当前 owner；payload I/O 和等待在锁外执行。完成记录直接打开
准确的累计内存 DIFF 版本（或旧文件载体），不联系上游、不重新转储，也不扫描 payload 推断完成。新命名 checkpoint 固定归并本地历史，接受并忽略 merge_ref=false；普通快照保留原策略。
已提交输出缺失或损坏明确报错。未完成 provider 不可用不是内容完成证明。

冻结对象提交后，启动失败会保留唯一的 memfd 及其资源责任，并以有上限的退避
间隔重试 Holder 启动。注册响应标为 `resource_retry` 时，原进程保留 lease；首次注册
和重连使用同一重试路径。ready 证据确认 Holder 独立接管，或保留来源已完成本地化之前，
捕获不得恢复执行、报告终态退出或完成 Runtime 清理。ready 通道失败不允许在原有子进程
仍存活时另起一个子进程。

子进程确已退出时，启动器先重放其准确 Split。只有明确确认未提交，才允许使用新 CID
启动替代进程。结果未知时保留旧重放键及冻结 FD。若 Split 已提交，生产者在清理前，
通过普通 Holder Runtime 本地化所保留 FD 的副本，继续由既有 R/H 责任覆盖；不再次拆账，
也不把旧 CID 绑定到另一进程。这一故障恢复可能使捕获完成等待本地化结束。

内容记录不保存资源余额、释放 ACK 或 RAMReleased。协调器把 CID 账户保存在
checkpoint 目录之外。旧描述版本 1 和旧已完成捕获记录仅在普通文件读取边界适配；
成套升级前必须排空旧活动责任。

整组就绪、所有权、退役、共享内存版本及升级回退要求见 [Checkpoint Holder](checkpoint-holder_zh.md)。

本地 tarstream 和 Bundle 捕获都能承载该描述。Bundle 薄适配器先提交小型描述和位图，
后台再提交 payload，各自使用普通不可变 Bundle 与既有 `file://...bundle@manifest:<key>`
引用；可移植导出继续使用既有 planned Bundle 行为。

公共制品 reader 将 holder 适配为 `sparse.Source`，复用 `CaptureMemory`、`DirtyMemory`、
`SelectMemory` 和 `fetch.NewLayered`，把内部图暴露为单层内存视图。候选地址与选中值
分离，保留历史选集边界和有序父层后缀，不建立 checkpoint 专用区间索引。
每个打开的图最多保留八个池内载体 FD，与现有 tarstream/Bundle 解析元数据分开管理；
重开校验原文件身份。统一对象使用对象 reader guard 保护重开和 provider 切换期间的
本地位图与 payload；其他载体要求既存目录 GC pin。八个槽位的上限仅覆盖 payload
载体，不包含各对象的 reader 锁描述符。为池化注册目录时不会创建该保护协议；外部来源（包括没有既存锁的 LocalDescriptor）保持原 FD/mmap 生命周期及
open 后 unlink 仍可读的行为。后来创建的锁不改变该图的既有判断。关闭时先等待文件
切换读者结束，再关池，最后释放目录 pin。

发布执行根时仍保持捕获语义：
脏页捕获合并本轮变化与可归并的历史脏页；工作集捕获的顶层 W 仅保留本轮工作集，
历史脏页合并为一个 H，排在原样保留的外部 `from_refs` 后缀之前。H 占用既有 64 个
父引用额度中的一个。快速捕获与原同步流程一样，在准备 holder 和冻结 guest 之前
校验完整预期配置；W 加 H 再加 64 个外部父层会提前拒绝，不提交该捕获，也不打开
这些外部父层。

节点本地对象作为内存 lower/import 时，普通发布和 rewrite 将其完整可见值与脏页
候选并集物化为一个普通 S；无论内部历史多少，均只占一个外部引用位置，不改变本轮
执行根的工作集覆盖范围。显式归并根，包括 `--reduce-ref=any`，可以直接读取并归并
本地完整视图及原外部引用链，因此能修复已有 W/H 对象在可移植展开后超过 64 项的
情况；普通发布仍明确报告容量错误。普通 S 缺少 `memory.dirty` 时全显式内容为脏的
兼容规则不变。
可移植发布和 rewrite（包括可移植 Bundle 输出）均物化为普通 S，不能把描述载体当成完整内存快照复制。
旧 reader 拒绝本地格式，新 reader 继续兼容普通快照。

<a id="memory-dirty"></a>

### 可选的 `memory.dirty` 元数据

普通规范 Snapshot S 包含三个条目，或在 `config.json`、`state.json`、`snapshot.cfg`
之后追加第四个条目 `memory.dirty`。`snapshot.cfg.version` 仍为 `1`，该元数据
不引入另一套 snapshot 配置 schema。

`memory.dirty` 以以下 16 字节头开始。全部整数字段采用小端；随后位图在每个字节
内部按低位优先排列。

| 字节偏移 | 宽度 | 字段 | 必须满足的值 |
| --- | --- | --- | --- |
| `0` | 4 字节，uint32 | `encoding_version` | `1` |
| `4` | 4 字节，uint32 | `page_shift` | `12`（每页 4096 字节） |
| `8` | 8 字节，uint64 | `memory_size` | 逻辑 memory payload 的精确字节数 |
| `16` | `ceil((memory_size / 4096) / 8)` 字节 | Dirty 位图 | 每个逻辑 4 KiB 页一位 |

条目存在时，`memory_size` 必须大于零、可被 4096 整除，并等于权威内存视图的大小。
条目长度必须精确为 `16 + ceil((memory_size / 4096) / 8)`，且不超过 64 MiB。
最后一个字节未使用的高位必须为零。置位页只能覆盖显式 Data/Zero；与任何 Hole
重叠均无效，包括仅占部分页的 Hole。覆盖校验扫描 sparse map，不读取 memory
payload。包含其他条目及全部 ZIP header 的完整规范 ZIP 还必须独立满足既有
64 MiB tail 预算；位图自己的上限不代表为它预留了同等空间。

条目**缺失**表示全部显式 Data/Zero 按 dirty；条目**存在且位图全零**表示没有 dirty，
两者不能互换。无论哪种情况，恢复始终读取完整层叠 Memory。这些标注用于捕获和历史
选集，不决定哪些字节组成恢复后的地址空间。新 reader 接受规范的三/四条目布局；
旧 reader 仅承诺其原有三条目图。

完整工件 reader 校验规范 ZIP 元数据与 CRC、位图编码和未用位，以及 sparse 覆盖。
`ReadConfig` 是 keep graph 选择使用的有界元数据路径：校验三/四条目布局、限额、
local/central header、`snapshot.cfg` CRC 及 dirty header 的几何，不读取位图 body、
CPU/state body 或 memory payload，不能替代完整工件验证。权威源码为
[dirty.go](../pkg/snapshotfile/dirty.go)、[snapshotfile.go](../pkg/snapshotfile/snapshotfile.go)
和 [config.go](../pkg/snapshotfile/config.go)。捕获、候选选择、重标注与预算退化由
[内存历史机制](memory_zh.md#checkpoint-changes)定义。

<a id="capture-graph"></a>

## Output graph 与 commit point

运行中 export 的依赖图：

```text
data/lower disk artifacts first
              |
              v
          Sandbox E last  <-- operation root / alias commit
```

Memory snapshot graph:

```text
disk dependencies -> Sandbox E -> Snapshot S
                                  ^ operation root / alias commit
```

Snapshot Bundle root Manifest是 S;Export Bundle root Manifest是 E. E、data/lower Manifest和 S memory dependencies属于同一个 planned Bundle graph. Writer emit metadata prefix前必须完成 admission、ordered source、parent copy和ref replacement plan.

<a id="capture-provenance"></a>

### Disk 与 memory provenance

```text
Disk provenance:   C0 + RunSourceBinding -> E/C1 disk graph
Memory provenance: MemorySourceBinding   -> S/from_refs
```

二者不共享schema. Re-snapshot可以独立merge disk layer或memory layer,不能借由一个旧`SnapshotConfig`同时修改两张graph.

Snapshot/export的dependency planning只物化没有portable provenance的节点本地依赖. 远端
`manifest://`保持原ref;已经located的file ref保持原ref;若logical Manifest来自located
Bundle,则改写为该Bundle的canonical located `@manifest` selector. 因此Manifest-backed
immutable root image不会在每次保存或发布快照时再生成一份`.overlay`,located parent chain
也不会被复制到新的publication directory. 未located的本地tarstream或Bundle依赖仍在
freeze前完整校验，在目标目录尚未拥有依赖时物化，避免产生依赖调用节点私有路径的portable root. 其中immutable
root carrier物化为`.image`;只有需要作为独立dependency保存的root/data writable layer物化为
`.overlay`. 当前root writable top由Sandbox E payload承载,不生成第二份`.overlay`.

从带有 holder 的 checkpoint 导出单盘时，发布器保护整个组，只打开指定磁盘。回放期间可以从 holder 读取冻结数据，版本提交后可读取本地版本。没有 holder 的 checkpoint 仍需本地版本。

单盘导出对已发布纯块层使用相同的来源规则。`DiskV1` 保留这些层的不可变引用，并按顺序列出新物化的层；目录输出继承既有私有载体，新生成 payload 才使用 mode；输出 Bundle 只包含需要发布的层。已发布父层仍位于原位置，因此接收端仍需相应的位置和密钥。源沙箱清理前，私有 checkpoint 版本和未发布 Bundle 成员需要物化。CLI 用法，以及容量、旧式格式和层数限制所需的来源读取，见[磁盘导出与绑定](configuration_zh.md#late-binding)。

<a id="checkpoint-history"></a>

### 托管 checkpoint 历史合并与选择性清理

内存选择机制由[checkpoint 内存变化](memory_zh.md#checkpoint-changes)定义；`memory.dirty` 的精确格式归[工件 schema](#memory-dirty)。

前缀必须属于当前沙箱的规范 `BaseDir/checkpoint`。先按完整来源绑定和 Bundle 实际成员选择
物理载体，再比较路径。named location 或外部模板是边界，即使文件可在本机读取、甚至映射
到同一路径也不能越界合并。该边界及其后的 lower refs 保持原顺序。local tarstream、Bundle
和混合载体使用相同规则。可写磁盘链始终吸收同设备的连续本地前缀，不受内存开关影响；
不可变 EROFS base 与 ext4 upper 保持分离。Data 和不透明 Zero 覆盖下层，Hole 向下穿透。
历史读取走宿主制品 stream，不读 guest memfd，因此不会扩大本轮工作集。

普通捕获在 guest freeze 前准备历史组合并直接流入最终 sink；命名本地快速捕获只记录内部父图，将历史物化延后至可移植导出。两者均复用 `fetch.NewLayered` 和 sparse run，
不缓存整镜像，也不生成多余整镜像中间副本。local 输出对 checkpoint 已拥有的复用依赖保留物理
selector；Bundle 输出继续使用既有成员复制发布路径。历史合并生成新内容身份；sink commit/close 和数据库提交之前，
旧来源始终有效。捕获或数据库提交失败都不能授权删除旧文件。

托管 Pause 提交精确 S/E 对（或 E-only 根）后，生命周期 owner 先结束普通运行，只有读写 fence 允许删除后才执行选择性清理。后台内存 holder 的 unit、资源、位图和内部依赖图持续保留，普通 paused 清理不能杀掉该进程。通用 FileSink、任意 `--output`、独立 `snapshot --resume`
和共享 build 阶段输入都不因此取得清理权。sandboxer 制品库解释保留集合；conductor 只通过
短生命周期 `node-ctl checkpoint-cleanup` 工具提供目录归属、路径、已提交的来源对及既有
lifecycle fence。portable Export 继续只使用已存储的来源对，不读取制品。token、公开结果、
base 格式和持久化 cleanup schema 均不改变。

对本地磁盘 Checkpoint E，keep plan 还记录它精确引用的 DIFF 版本。当前 E 和显式保留的 E
共同贡献磁盘版本. 调用方可通过 `artifact.Checkpoint.Retain` 提供额外的不可变 E 或 S/E 对,
清理取这些来源与当前来源的文件和 DIFF 版本依赖并集. 删除前先规范化并校验全部来源.
固定 `.sandbox` 和 `.snapshot` 别名仍只跟随当前来源. 仅为内存保留历史 S 不会顺带
保留其旧磁盘 Checkpoint. 清理先取得目录
owner，验证完整保留集，再通过 metadata backend 分批删除无用版本、retire 不再
需要的 DIFF。已有 read pin 延后物理回收。此过程不打开活动 Disk，也不解密
guest 页；保留集或目录身份检查失败时不会开始修改。

保留集合包含当前及显式保留的 S/E、历史内存载体、对应磁盘/upper/不可变 base 载体及复用文件。历史 S
的旧 E 不是磁盘依赖。Bundle 任一成员仍被使用就保留整个物理载体。比较 basename 前先解析
source/location 绑定。选择只读取有界的当前小型元数据与 Bundle 索引，不读取旧候选 payload，
不计算整镜像摘要；此操作无需 Snapshot 的 CPU/state body。kernel/runtime 的
basename identity 绑定宿主提供的启动文件，不是 checkpoint payload 依赖。keep plan 或 reader Close 出错时
不删除任何文件。
若 `from_refs` 内存 lower 是有记录的节点本地内存对象，通过准确的载体 digest 与 inode
识别并保留其位图、payload、capture record 和内部父图，包括经命名 location 访问的情况。
普通 lower 仍保持不透明，不递归引入 lower 历史的执行、磁盘或外部内存配置依赖。
新捕获从 `.holder` 内容记录枚举；恢复与 GC 校验完整内容图。旧
`current-memory.json` 仅定位已完成的旧捕获。资源计账独立枚举 CID 账户。

Bundle 候选来源的 location 仅在既有选择器访问该来源时解析：先当前 Bundle，再按顺序
查询 refs，最后查询远端。当前 Bundle 命中时不要求无用 location 可解析；不可用候选可继续
查找，损坏候选和已选定来源的错误仍然失败。删除前必须验证完整保留集合；当前来源可为空或 portable，历史保留项不能成为当前别名。

checkpoint 目录及其祖先路径都必须不含符号链接，解析后的物理路径应与配置路径相同。
沙箱 base 目录应配置为实际规范路径；拒绝目录内部的异常链接是另一项保护，不代表支持
通过符号链接配置 base 路径。

只处理已验证专属 checkpoint 的直接目录项：64 位小写十六进制 digest/key 加 `.snapshot`、
`.sandbox`、`.overlay`、`.image`、`.bundle` 的成品必须是普通文件；捕获 partial 必须完整匹配
`<producer-SandboxID>.<kind>.<uint32十进制>.partial`（包括 bundle，除 `0` 外不得有前导零）；
固定 `<sid>.snapshot`/`<sid>.sandbox` 别名和 `.<sid>.<role>.<32位小写hex>.tmp` 必须是符合生产端
basename target 约定的符号链接。SandboxID 不等于 PathID 或 StableID。未知名字、其他 SID、
前缀碰撞、格式近似但非法的名字、目录和异常链接一律保留。未完成 partial 无需内容校验。
固定别名只有指向对应当前 S/E root 的载体时才保留；即使 E 成员仍使用同一 Bundle，
E-only 也会删除旧 S 别名。Snapshot 捕获只提交 S 别名，E 身份取自持久 S/E 对，不要求
存在 E 别名。清理只 unlink 可识别别名本身，不跟随链接，不递归删除目录；dirfd 操作保证路径发生竞态时
unlink 仍被限制在原目录内。

新来源已提交后，即使清理失败，Pause 仍成功。内存读者持有 pin、无法取得回收独占锁时，
`CleanupCheckpoint` 可先撤销不可达的后端版本，再返回
`artifact.ErrCheckpointMemoryReadersBusy`；被 pin 的物理文件不变。管理端可延期这次回收，继续完成普通 paused
运行资源清理，无需等待内存保存。run-end worker 在 R0 清理和 runner fence 完成后
重试 paused 回收；内容完成独立允许后续回收，包括 RunDir ownership 已清空的情况。

其他清理失败仍保留最后一个持久 RunDir ownership 标记，直到 checkpoint 清理和既有
paused 收尾均成功。既有 worker 在 SID lifecycle lock 下重新读取当前来源重试，重启后
也如此。active 或 detached export 的读取 fence 在其完成前持续有效；清理
不会持锁等待需要同一锁完成的 export。Resume/Wake/Exec 遵守既有 pending-cleanup admission
合同。候选已不存在视为完成；权限、I/O 和身份错误继续保留重试责任。延期回收不授权
硬删除或释放内存 holder。普通 Kill 和 BuildBaseDir 终态删除仍由原 finalizer 负责；
此步骤不回收任何共享或外部制品。

`artifact.Checkpoint.Retain` 必须是显式完整集合，nil 表示未知并拒绝。调用方在操作
期间保持外部注册表保护；DirectoryOwner 本身不足以保护外部登记。后代仍需要的后端
不能撤销。持久父边提交与后端删除共用各来源目录的 `.checkpoint-sources.lock`，
多目录按规范路径顺序取锁。已打开的 reader 保证续读，不授权撤销之后再发布新父边。
普通捕获无需创建未使用的 checkpoint 目标目录；即使该目录尚不存在，实际本地父来源
所在目录仍参与同一保护边界。

运行实例分别补入当前磁盘 E 和内存依赖。恢复旧磁盘版本可能物化新的 E，而内存仍
来自所选 S；二者不能拼成新的 S/E 对。可信运行时的 `MemoryRefs` 只保留内存图，
不把历史执行/磁盘配置提升为当前依赖。

统一内容记录使用版本 1；兼容 CaptureState 投影采用生命周期版本 4，不成为第二份可写
内容权威。新 S 描述使用版本 2 和精确 MEM_ID。旧完成文件记录可读，但旧活动 FD/RAM pin
责任会阻止升级。

公开 Checkpoint 删除先撤销名称并释放名额，已打开的强类型视图及后代继续有效。
内部内容 DELETE 是后续独立步骤，要求调用方提供完整 keep graph：当前及保留根、
内存父层、Live imports、挂载磁盘、Bundle 成员关系和正在打开的读者保护均参与。
后台 owner 本身不是引用根。

删除先取得发布 fence，验证引用图，取得对象删除保护并持久标记 deleting；随后拒绝
新 Open、Retain 和完成提交。RPC、取消或等待 writer/source I/O 前释放发布 fence。
没有已提交 intent 的直接 DELETE 会被拒绝。另一个对象的读者不妨碍删除本无引用对象；
本对象已有读者返回 IN_USE，不强杀读者。

取消等待准确 writer 和来源读取退出，只删除已登记的本任务暂存及候选输出，再提交
deleted。共享 blob 仍由普通引用图 GC 决定。旧 owner 的完成、进度或错误更新不能覆盖
deleting/deleted。重启/GC 可继续处理提交 intent 后尚未发出 RPC，或写完候选输出但
尚未提交完成记录的状态。删除开始后，清理重试不重开上游，也不重新保存。
资源释放仍是内容目录之外的独立 CID 事务。

<a id="secret-plugins"></a>

## 通过 Secret plugin 获取客户密钥

`MANIFEST_KEY` 和 `manifest.key` 支持 64 字符十六进制客户密钥或 Secret plugin
引用，仍以 `MANIFEST_KEY` 为优先。配置和进程环境保留引用文本；制品访问需要密钥
时，由 accelerator SDK 取得实际的 32 字节密钥。

```bash
export KUASAR_SECRET_PLUGINS='kms::/run/secret-broker.sock:cache_ttl=30s:cache_size=4k'
export MANIFEST_KEY='@kms/tenant-a/manifest-v1'
```

运行 `sandbox-ctl` 的宿主进程必须能访问 broker socket，包括容器挂载边界内的
访问。应在启动进程前配置其环境；Guest 不需要 broker socket 或客户密钥。
YAML 中的引用必须加引号，例如 `key: "@kms/tenant-a/manifest-v1"`。

SDK 按第一个 `/` 分离插件名，其余 key 作为不透明文本保留，可含后续 `/`、`_`，
但不能包含冒号或空白。插件未配置或解析失败直接报错，不回退为配置文件中的密钥。
内容 ID 和 `manifest://...` 等制品引用继续使用原有语法。

每个 `ProcessStorage` 最多解析一次客户密钥，其 Manifest、Bundle、本地及命名
位置 tarstream、DIFF、借用视图和 checkpoint 保存均使用该结果。插件缓存 TTL
只控制之后的 SDK 解析，不会让现有存储对象自动换钥。使用稳定、带版本的密钥名称，
并在仍需读取加密制品时保留对应密钥。SDK 嵌入方继续通过
`NewProcessStorageWithCustomerKey` 提供作用域内的解析器。

<a id="artifact-publication"></a>

## 本地与命名位置的 tarstream 加密

两项策略共用同一把客户密钥，各自有独立的默认值。

```yaml
crypto:
  local: off
  ref: required
```

`crypto.local` 管理本地工作文件、活动 DIFF、checkpoint 和本地物化文件。默认 `off` 读写明文。设为 `auto` 时可以读取明文和认证通过的密文，新写入加密。设为 `required` 时还会拒绝本地明文输入。checkpoint 的内部临时物化文件在发布前始终属于本地域。

`crypto.ref` 管理实际从命名位置读取或向其写出的 tarstream。其默认值为 `auto`，与 `local` 的取值无关。原样保留已发布依赖的引用不属于读取，也不会对该父层重新应用加密策略。

| `crypto.ref` | 读取明文 | 以正确密钥读取密文 | 新 tarstream |
| --- | --- | --- | --- |
| `off` | 允许 | 拒绝 | 明文，`@digest` |
| `auto` | 允许 | 允许 | 密文，`@hmac` |
| `required` | 拒绝 | 允许 | 密文，`@hmac` |

使用上例配置，VM 可以生成本地明文 checkpoint，发布密文 E/S，用同一把密钥恢复，再写出新的本地明文 DIFF。不提供配置文件时，`sandbox-ctl publish --to-ref-location` 使用 `ref: auto`，需要有效的 `MANIFEST_KEY`。无配置调用 `info`、`run --from` 或 `run --restore` 打开该命名引用时，传入同一把密钥。密钥缺失或错误、认证失败、身份不匹配都会报错。SDK 调用方通过 `NewProcessStorageWithCustomerKey` 显式传入密钥解析器。

已有 `local: off` 的部署升级后，新发布到命名位置的 tarstream 需要密钥。要沿用升级前的发布策略，请将原 `local` 的值显式填入 `ref`。原先使用 `local: required` 且仍需在读取命名位置文件时拒绝明文的部署，应明确配置 `ref: required`。请与支持该字段的 sandboxer 一起启用。旧 loader 可能接受这份 YAML 并忽略该字段。

发布时原样保留已发布的磁盘和内存父引用，不打开或校验对应文件。普通 E/S 发布、Bundle 发布和直接 `PublishSource` 都遵循此规则；不会仅为保留引用而要求父位置映射、父文件可用或父层密钥。发布不会验证或迁移整个历史引用图。真正发生的读取仍执行配置的加密策略和预期身份校验，包括物化 checkpoint、转换源，以及为确认 checkpoint 元数据而读取当前选中 E。新目标及目标碰撞复用仍要完整校验数据流。Manifest 和 Bundle 沿用原有编码、认证与精确复制语义；来源选择和传输实际需要的 carrier 读取仍然保留。

复用发布目标位置已经存在的输出文件时，必须重新验证 role、logical size、content identity 和完整 stream。 Local output与named ref-location的commit策略刻意分离. Artifact capture/publication只定义logical completion,不定义stable-storage durability:local output依赖完整写入、`Close()`检查、内容寻址no-replace rename与alias atomic rename;named-location依赖`O_EXCL`写入、`Close()`检查、最终路径reopen/full verification与路径身份检查. 两种 artifact-publication 路径都不执行显式 file/directory flush，物理写回由文件系统或底层存储实现定义；这不同于 [Strict encoding 与 limits](#encoding-limits) 中执行 fsync 的 run-directory C0 写入。

<a id="local-output"></a>

### Local output

`snapshot/export --output` 的 `FileSink` 在output directory中写unique same-directory temp,完整写入并检查`Close`错误,再以`renameat2(RENAME_NOREPLACE)`完成O(1) final commit. `BundleSink`同样以当前atomic no-replace rename提交完整Bundle;两条本地路径都不会为了final commit再读取并复制完整artifact. Root成功后,semantic alias用随机temporary symlink + atomic rename更新. Alias target和existing entry都以`NOFOLLOW`/`lstat` fail closed,不会把regular file或directory替换成symlink;commit由完整写入、`Close()`检查与atomic rename定义,不执行显式file/directory fsync. 因此local output要求节点本地filesystem提供这些atomic rename和symlink语义.

<a id="named-output"></a>

### Named ref-location

`publish/upload-snapshot --to-ref-location`不复用`FileSink`或`BundleSink`. Tarstream carrier在自身marker中保存payload boundary和payload commitment;完整读取会用payload bytes复验该声明. 打开carrier后可直接提供identity. E/S只替换dense metadata tail时,carrier用旧payload commitment和新tail以O(tail)工作量推导新identity,不读取GiB级payload,也没有首次`io.Discard`编码. Location target取得carrier给出的scheme/digest后,以`O_CREATE|O_EXCL`直接创建`<digest>.image|overlay|sandbox|snapshot`;canonical encoding是shared target中的唯一完整write. `.image`承载immutable root image,`.overlay`只承载独立的writable disk dependency;Sandbox E payload不会重复发布为`.overlay`. Plaintext输出使用`@digest`,codec-backed输出使用`@hmac`. Target directory中没有完整temp/staging副本,也不创建`<sid>.sandbox`、`<sid>.snapshot`或任何其他semantic alias.

文件目标仅接受内容提供方准备好的视图。若固定版本的 DIFF 缺少正文摘要，提供方在首次请求时测量一次。复用同一个 pin 可复用正文摘要，重新获取 pin 可能需要再次扫描。提供方返回错误时，发布立即失败。

新建文件的权限为 `0644`。发布方使用 `tarstream.PreparedWrite` 写出已声明的摘要，不再对正文求摘要。发布方核对计划编码长度、刷新缓冲后实际写入的字节数和重新打开后的文件长度。在 owned write fd 仍打开时以 `lstat` + `SameFile` 确认 canonical path 仍指向本次 `O_EXCL` 创建的 inode；metadata-only guard fd 在 `Close` 前固定该 inode，写入描述符只关闭一次。Publisher 随后以 `O_RDONLY|O_NOFOLLOW`（另含 nonblocking，避免意外 FIFO 阻塞验证）重新打开并完整验证regular file、role/payload name、logical size、canonical tarstream、marker、codec、crypto policy、digest scheme/digest和完整 sequential stream；验证后还会再次核对 path identity。Existing final 走同一完整验证；验证成功后直接复用,inode和bytes不改变.

写入、刷新缓冲或关闭错误可能在全部字节已经可读后才返回，不能单凭这些错误删除文件。发布方仍会关闭写入描述符并尝试重开验收；若文件满足本次发布的全部要求，且请求仍有效，完整校验通过后可将迟发的写入或关闭错误恢复为文件发布成功。取消、源变化、源读取失败或缺少校验所需的预期信息仍返回错误，完整或无法确认完整性的文件均保留。请求取消后不另行启动长时间校验。新增校验仅发生在原来提前退出的错误路径，正常成功路径的校验工作保持不变。单个文件验收成功不代表整条依赖图发布完成，也不免除本次请求的其他要求。

仅使用已有的精确 Manifest 选择组装新 Bundle 时，提供方通过有序键列表确定文件名，命名无需读取 Chunk。每个来源 Reader 都须提供选中的对象。重复引用保留层序。同一 Reader 的每个 Manifest 和共享 Chunk 在一轮编码中只复制并校验一次。新建目标只编码一次。复用已有目标仍须生成参考编码并比较物理内容。含新生成内容的输入仍须先执行一次准备。

当 Manifest Bundle 中选定的 E 已经具有可移植的磁盘引用时，发布沿用其既有 Manifest 身份。来源选择保持当前 Bundle、按序 refs、最后 remote 的优先级。远端 Manifest 引用原样保留，不获取其 payload。选中的命名 Bundle 保留在原位置：来源选择可能读取成员索引，但 location 发布不会仅为保留该绑定而验证或复制其 payload。Location target 验证本次实际复制的所选 Manifest，包括 recorded admission、physical keys 和 crypto domain，再按顺序精确复制同目录依赖 Bundle，最后发布 root `<key>.bundle`。每个共享 final 仍只写一次；复制后重新打开，验证 canonical Bundle/root 并与 source 逐字节比较，最后通过 target fd 再次严格验证复制的所选内容。将选中的 Bundle 上传到 Manifest store 时，仍读取并验证实际传输的物理对象。该路径不创建 `.snapshot`/`.sandbox` 替身，也不改写 Bundle 内的 `snapshot.cfg`。

当选定的 E 仍含本地磁盘 Checkpoint 时，发布读取固定的 DIFF 版本，按 `--mode` 生成可移植的磁盘 payload：目录输出使用对应角色的 tarstream 或 Manifest Bundle，Store 输出直接使用 Manifest/Chunks。选定的 S 保留实际内存载体，只将 `sandbox_ref` 改为已发布的 E。已有具名位置的底盘保留原选择器。所需写入及重开验证完成后，发布才返回根引用。

Final path在write完成前会短暂可见. 正常consumer只能使用publisher成功返回的root ref;publisher仍按dependencies first、root last顺序发布. Concurrent publisher遇到partial final时重新打开并做有限、context-aware exponential-backoff验证;若writer在窗口内完成则复用. bounded retry后仍不完整或invalid时fail closed并提示显式cleanup/repair,不会删除unknown owner的path. Symlink、directory、FIFO和其他non-regular final同样拒绝且不删除。清理必须同时满足三个条件：独立确认文件未完成、本发布方成功执行 `O_EXCL` 创建、路径仍指向所记录的 inode。仅有所有权不够，因为其他发布方可能已经验收了完整文件。所有权未知的遗留文件由显式 cleanup/GC 处理。

<a id="single-root-bundle"></a>

### Single-root image/Sandbox/Snapshot Manifest Bundle

`NewSingleRootBundlePublisher` 是已经组装好的 `RoleImage`、`RoleSandbox` 或 `RoleSnapshot`
`sparse.Source` 的 typed named-location sink。数据流是：

```text
logical source
  -> Manifest ingest with fixed write admission/customer key
  -> deterministic identity pass to a streaming hash sink
  -> replay the fixed source with the same key, admission and encoding options
  -> exclusive-create content-addressed <root>.bundle
  -> reopen/strict validate
  -> file://<root>.bundle@manifest:<root>@location:<name>
```

已组装的 E/S 可以包含已经发布的命名引用。`NewSingleRootBundlePublisher` 原样保留这些引用，不需要输入位置映射，也不读取父文件，只把新的 Bundle 写入指定输出位置。`RoleSnapshot` 的 `PublishSource` 还要求传入已知的 portable `sandbox_ref`，见[发布结果报告](#publication-report)。

source 支持重复读取。第一遍保留根 Manifest key、完整 Bundle 的物理摘要及格式元数据，编码后的 Chunk 字节随处理释放。第二遍直接写入最终 `<root>.bundle`，并核对生成根与预计算身份一致。一次 publish 只解析一次客户密钥，两遍共用相同 admission 与编码参数。

唯一创建的文件是最终 Bundle，包含这个 logical root 的 Manifest 和 Chunk。发布使用有界 Chunk 工作缓冲并保留 payload 稀疏性。typed 调用点提供逻辑角色；image、Sandbox 和 Snapshot reader 保持各自 schema 校验。复用已有目标时，验证 admission、根、认证内容与完整物理身份。并发 writer 通过有界等待、exclusive create 与完整校验收敛。这里沿用相同的完成与清理规则：迟发的写入或关闭错误可由完整校验恢复为成功；取消、源变化、源不可读或缺少预期物理身份时，保留无法确认的文件并返回错误。只清理独立确认未完成且仍由本发布方拥有的 final。路径被替换时保留替换者的 inode，返回所有权错误。

Tarstream 与 Bundle 都是 physical carrier，不是 logical role。Tarstream 包含单一
role-specific payload 与 sparse envelope，使用 `@digest`/`@hmac` identity；Bundle
包含 Manifest/chunk records、write admission与可选local encryption，使用
`@manifest` root identity。single-root Bundle publication不得先建立 tarstream，反之也
不得仅按 `.image`/`.sandbox` 扩展名推导 Bundle root。

因此 named location 只依赖 `mkdir`、exclusive create、write、read、stat/fstat/lstat、权限设置、seek/pread、close，以及删除本进程拥有的不完整文件。它不依赖 rename/renameat2、symlink、hardlink、reflink、文件系统空洞保留、advisory lock 或 lock file，也不执行显式 file/directory sync。文件发布成功要求关闭独占写入描述符后，从最终路径重新打开并完整校验，通过路径身份检查，并满足上述请求及来源要求；物理写回由文件系统或底层存储实现定义。

Active encrypted `.overlay.diff` 保持KDXTS格式. Export只读取decrypt后的Disk SnapshotView并创建新的immutable logical artifact,绝不把ZIP追加到active diff.

<a id="manifest-upload"></a>

## Manifest upload

已经组装好的 image 或顶层 Sandbox E 可通过
`NewManifestPublisher(...).PublishSource(ctx, RoleImage|RoleSandbox, source)`
直接 ingest。调用者保留 source ownership；该路径不生成 local tarstream，Chunks
与去重对象先写，root Manifest最后写入并返回`manifest://<root>`。

Local tarstream graph按照bottom-up顺序ingest:

```text
data/lower -> E -> S
```

已经portable的Manifest或located dependency保持原ref,不会先materialize再重写. Bundle root走exact-upload快路径:强制验证选择的Manifest closure、recorded admission和physical objects,原样上传Chunk/Manifest,root Manifest最后提交;root key和`snapshot.cfg`不变. 因此Bundle内已有的located selector仍要求consumer配置对应ref-location,不会被暗中改写成Manifest ref. Customer key、chunk/Manifest crypto、content verification和store generation admission沿用manifest config. E是export root,S是snapshot root.

<a id="manifest-bundle"></a>

## Manifest Bundle

Bundle在pause前完成:

- write admission;
- portable dependency retention和located Bundle selector rewrite;
- unlocated local dependency materialization plan;
- current operation依赖集合;
- unlocated parent Bundle精确Manifest copy或remote fallback;located parent保留canonical selector;
- local tarstream dependency ingest;
- all ref replacements.

然后writer一次性emit metadata prefix,写入Manifest/Chunk,最后以E或S root key finalize. `FullVerify`使用完整expected Manifest集合. V1不以外层ZIP magic推断E/S.

<a id="publication-graph"></a>

## Publish graph

Local tarstream Publish E:

```text
parse E -> enumerate E explicit disk refs bottom-up
        -> publish node-local payload dependencies -> rewrite those refs
        -> rebuild E -> publish E last
```

`self` 永不重写. 父 `.sandbox` 作为writable disk layer时发布为`.overlay` payload;作为two-disk root image carrier时提取EROFS payload与image config并发布为`.image`. 两种情况都不递归父config graph.

Local tarstream Publish S:

```text
publish memory from_refs as opaque memory layers
publish node-local S.sandbox_ref E graph
rewrite node-local sandbox_ref
rebuild S -> publish S last
```

当前 S 定义有序内存列表，并选择当前 E 磁盘图。内存父层贡献自身 memory payload。普通发布可以保留 portable 依赖并采用 Bundle exact-copy/upload。请求引用改写时，根据选定目标重建逻辑 S/E，Bundle 范围内的依赖获得有效的输出绑定。

<a id="atomicity"></a>

## Atomicity 与 determinism

Portable YAML和E/S ZIP使用canonical order、fixed metadata和bounded bytes. Local `FileSink`/`BundleSink`保持same-directory temp、完整写入/`Close()`检查和atomic no-replace rename,final commit是O(1);alias只在root commit后更新. artifact capture/publication只定义logical completion,不定义stable-storage durability;两条本地路径都不执行显式file/directory fsync,物理写回由文件系统或底层存储实现定义. Named ref-location采用独立的exclusive-create + checked-write/copy-once + reopen-full-verify协议;tarstream由carrier直接提供identity,Bundle保持exact bytes,两者都不进入local sink的capture/commit路径.

多盘顺序固定为data disks first、root E last. Snapshot随后写memory S last. 这让S/E root成为可审计的graph commit point.

<a id="streaming"></a>

## Streaming 与 memory use

- Sparse tarstream不spool logical stream到disk.
- Manifest ingest只读取resident extents.
- E/S 大 payload 不暂存到 per-run `/run` directory；CH 有界 config/state staging files 放在该处。调用者选择的 output directory 属于独立路径，并占用所选文件系统容量。named-location Bundle publication 通过流式预计算身份，仅写入最终内容寻址文件。
- Bundle dependency plan在pause前执行remote I/O和admission.
- V1 `--resume` 可以在sink写完整期间保持VM paused,换取SnapshotView稳定性.

<a id="compatibility"></a>

## 制品兼容边界

本切换直接替换旧snapshot provenance. 旧`SnapshotConfig`若包含resource/runtime/root/data/launch字段会返回明确unsupported error. 不提供 old-format alias、dual reader、migration shim、feature flag 或 zero-memory compatibility path。[子命令总览](runtime_zh.md#operations) 的 `upload-snapshot` CLI alias 不提供格式兼容。

E2B mapping只发生在orchestrator层:

```text
E2B memory=false
  -> sandbox-ctl export
  -> Sandbox resume source
  -> explicit sandbox-ctl run --from

E2B memory=true
  -> sandbox-ctl snapshot
  -> Snapshot resume source
  -> sandbox-ctl run --restore
```

S/E 后缀几何、确定性 ZIP 编码及 sparse prefix/append 视图由 `accelerator/pkg/tailzip` 实现。Sandboxer 提供有序角色条目与大小上限；Sandbox/Snapshot 模块保留 portable config、JSON/state 和设备拓扑校验。逻辑引用位置共用 `manifest.RefLocations`。

<a id="physical-retirement"></a>

## 冻结 Runtime 的延后物理退役

逻辑 Runtime 退役与物理清理仍是不同阶段。不可逆 Checkpoint 提交后，Runtime 阻止旧
执行继续，等待 backends 结束，释放普通磁盘及 RunDir 所有权，并封存 usage。
Reset TAP 关闭暂停 CH 的 TAP/TAPFD 引用，不执行 Guest 热拔插或恢复设备，
随后 sandbox-ctl 发送 SIGKILL。只有成功停止旧执行、具备精确 VMM 身份并协商宿主/
协调器能力，才能在 CH 完全退出前发布 RuntimeRetired。既有 TAPFD OPEN 只在原总
超时内重试明确的 TUNSETIFF EBUSY。

独立 Holder 此时已持有已提交冻结内容；受管模式还持有转移后的内存额度。原 Runtime
的清理 worker 独立等待唯一 CH reaper，并释放私有映射，不依赖 Holder 本地化。
CH 延迟退出只延迟 R0 资源结束和 H0 最终额度释放，不阻塞逻辑退役及独立准入的 R1。
内容记录的 ExecutionRetired 只表示逻辑边界，不是物理释放证明。

资源 inventory 核验精确 boot ID、PID/start time 及自有 cgroup 身份。H0 可以先结束
内容工作，但只有 H0 和来源 R0 都结束后才释放固定额度；H0 先死亡时保留该额度。
退役 CH 清理不重写共享 usage 路径，未观测的原生 CPU 尾段未知。可移植 S/E、Bundle
和 tarstream 格式不变。排空旧活动责任后成套部署，旧已完成制品仅在普通读取边界适配。

<a id="related"></a>

## 相关文档

[Runtime：启动、控制、捕获与恢复](runtime_zh.md) | [Sandbox 配置参考](configuration_zh.md) | [Guest 内存与按需恢复](memory_zh.md) | [块存储：设备、可写状态与 Checkpoint](block-storage_zh.md) | [资源控制与 Usage 计量](resources_zh.md) | [Guest ABI：启动、应用与 Host 协议](guest-abi_zh.md) | [VMM 集成与 Cloud Hypervisor 补丁](vmm_zh.md)

[组件入口](../README_zh.md) · [构建与补丁材料](../native-deps/README_zh.md)

### 受管 Live 发布

`PlanCheckpointLive` 按源沙箱、保留版本和冻结制品信息生成 `live://` 短引用。快照附带捕获时的 runtime。通过 `LivePlan.Checkpoint` 保存整机计划，选取纯磁盘视图或单盘。重建时指定原冻结 E，放行前核对实际服务集合。升级发布端前先排空旧的 Live 发布。

专用启动器在 FD 3 交付已连接的数据流，在 FD 4 交付本机 Unix 控制流。`publish --live=fd:3 --live-gate-fd=4` 接收一次 PREPARE，用 READY 返回所选报告，完整收到 GO 后才开始传输。启动器随描述符读取消费 PREPARE 类型字节时设置 `KUASAR_LIVE_PREPARE_TYPE=1`。GO 前中止或断开控制流，数据连接不会发送内容。独立 FD 模式保持原行为。

`LiveCheckpointStatus` 在本地核对指定的绑定。在线写入者可供读取时，接收端仍可能尚未本地化。`ctl.ReconcileLiveDisk` 无需补交描述符即可核对原运行代次和绑定请求。未决请求继续等待，确认未提交后同一尝试不能再迟到提交。

模板预留空槽时，首次启动配置中还没有这块盘的 Live 引用。接收者已提前就绪的情况下，
使用 `run --live-prestarted`，同时传入 `--enable-checkpoint` 及与接收者一致的
`--sandbox-id`。运行时就绪后即可通过已有绑定接盘。此选项与 `--live-from` 互斥。

#### 本地化前读取 Live 磁盘

双方支持按需布局时，E、overlay 和 image 完成身份、范围和元数据校验后即可打开。读取 E 的 ZIP 尾部只查询所需字节。首次查询未知布局需要一次网络往返。直接读取一段连续 Data 时，同一次请求即可取得数据。Hole 允许读取父层，显式 Zero 遮挡父层。未验证区间保持未知。

现有 HTTP/2 制品流通过请求和响应头 `Kuasar-Live-Layout: ranges-v1` 协商。REGISTER 和 META 编码不变。GET_RUNS（11）使用与 READ 相同的请求 ID、字节偏移、长度和优先级字段。RUNS 响应携带相同 ID，返回非空连续前缀。前台直接读可追加字节 1，允许整段为 Data 时直接返回 DATA。后台保存最多并发查询八个 128 MiB 窗口，每次最多返回 1024 段，并根据短回复调整后续窗口。布局和数据请求共用额度、优先级、取消机制和已认证连接。

前台复用 READ 或 GET_RUNS 时，等待重新打开流的请求也能提优。请求已发出时，协商成功的节点按请求 ID 提优，并将信号传给上游。旧端仍使用 ID 为零的完整布局提优信号。级联发布时，后台布局查询不会阻塞其他区间的独立 Live 前台读取。Live 注册和接收端 Holder 均为前台预留最后一个名额。Holder 在本机套接字上传递优先级、提优和取消信号，收到终态响应后才释放额度。按字节读取可能在页内结束，发布时先查明未知边界，再编码稀疏布局。按需查询和完整布局回复主动截断窗口时按页对齐。重连到旧发布端时，即使逻辑布局已全部缓存，也会重新获取该端的物理 READ 分段。

请同时升级发布端、接收端及链接 Holder 客户端的程序以缩短打开时间。旧端继续交换完整布局，S 和内存保留原有校验。协商后的协议错误会直接导致操作失败。重连时重新验证范围和元数据，保留已验证区间。仅在布局完整时声明 `haveLayout`。本地完成仍须通过保存校验和交接。切换时在途请求排空后才释放上游。
