[English](disk-qos-linux.md) | [简体中文](disk-qos-linux_zh.md)

# Linux 宿主 I/O 控制

`resources.diff_cow` 管理 sandboxer 的速率和脏内存预算。本文另外说明 diffstore
线程 I/O 优先级，以及 runner/builder service 的宿主块 I/O 控制。它们作用于不同
边界，不提供最低吞吐量或延迟保证。

<a id="io-control-boundaries"></a>

## 选择控制边界

| 目标 | 控制项 | 计量对象 |
| --- | --- | --- |
| 限制 Guest 磁盘请求速率 | [`resources.diff_cow` 带宽/IOPS 字段](configuration_zh.md#diff-cow-policy) | Sandboxer 准入的逻辑读写请求；总限额与每盘限额同时生效。 |
| 限制待刷写脏数据 | 同一策略中的 `max_dirty_size` 和 `max_dirty_size_per_disk` | 包括在途写回的脏缓存预留，属于内存额度。 |
| 在竞争中优先处理 diffstore 物理读写 | [DIO 优先级](#dio-priority) | 临时线程 I/O 优先级，效果由活动块调度器决定。 |
| 限制完整 runner/build 的宿主块流量 | [父 service I/O 限额](#service-policy) | 选定设备上归属该 service 及其后代的宿主块 I/O。 |

Guest 请求限额不能覆盖全部宿主制品写入。例如，快照输出和发布会产生额外宿主 I/O。
需要通过限额保护 backing device、覆盖全部归属工作时，应设置父 service 限额，
并按下文验证进程和设备归属。缓存、请求合并和写回会改变 I/O 流，逻辑 IOPS 和
宿主 IOPS 不能互相推算。

<a id="dio-priority"></a>

## Diffstore DIO 优先级

diffstore 的公共定位读写 helper 会在实际同步 I/O 期间尝试使用 best-effort class
的最高等级 `BE0`，原有 EINTR 重试循环包含在同一次作用域中，无新增配置项。
已有 RT、BE0，以及 I/O 优先级未设置但 CPU 策略为 FIFO、RR、DEADLINE 的线程，
保留已有的更高优先级，在原调用线程执行。

需要临时提升时，由 helper 独占生命周期的 goroutine 执行 I/O。结束后恢复执行
线程的完整原始优先级值。恢复失败时，该 goroutine 保留自己的线程锁并返回，
由 Go runtime 将该线程移出调度池：普通 OS 线程终止，初始 OS 线程则永久停用，
两者都不会再运行其他 goroutine。安全性不依赖 export/main 等任意调用方退出，
也不依赖已经固定线程的 vhost worker 如何执行自己的解锁 defer。

查询、设置、恢复优先级失败，只按有限的失败阶段各记录一次降级告警。它们不
替换真实 I/O 的字节数或错误，不使成功写变成失败，不引起重放，也不引入新的
cache fatal 条件。真实 I/O 错误继续按已有逻辑处理；部分完成的 I/O 不会因为
优先级管理失败而重新执行。

### 生效条件与成本

- 优先级效果依赖调度器。BFQ 区分 BE 等级；普通 `nice=0` 线程的未设置优先级
  通常对应 BE4。
- 按 class 调度的 mq-deadline 实现（包括已核对的 Linux 6.18）把 NONE 和 BE
  放入同一 class 队列，BE0 相比 BE4 不获得独立的 BE 等级调度份额。
- helper 不发现、验证或切换宿主调度器。`ioprio_set` 成功不代表物理设备收益。
  在不区分 BE 等级的设备上，helper 的执行成本仍然存在；cgroup 优先级策略及
  上层资源约束也可能影响实际结果。
- 请求 O_DIRECT 不等于证明绕过物理缓存。现有路径退回 buffered write 后，
  后续文件系统异步写回通常不继承生成脏页线程的临时 ioprio。
- 从已固定线程的 vhost worker 转交 I/O 有可测成本。cache hit 不进入该 syscall
  helper，但频繁的小 DIO 可能明显受影响。需要对目标设备和负载验收，不能预设
  端到端性能一定提升；使用下文的[可重复测量方法](#measure-overhead)。

如果部署需要利用 BE 等级区分，应在宿主准备阶段选择并验证支持该能力的调度器，
例如 BFQ。先确认内核支持，再用实际混合负载对比后推广。活动调度器忽略 BE 等级时，
仅 `ioprio_set` 成功无法产生该优先级差异。

作用域只覆盖 diffstore 公共 DIO read/write 路径，不永久提升整个 vhost worker，
不额外为每盘固定一个长期 OS 线程，也不新增全局 I/O 队列。

<a id="backing-device"></a>

## 确认宿主 backing device

在原生宿主上选择实际存在的 diff 文件，先做只读检查：

```sh
DIFF_PATH=/absolute/path/to/an/existing/diff-file
findmnt -T "$DIFF_PATH" -o TARGET,SOURCE,FSTYPE,MAJ:MIN
lsblk -o NAME,TYPE,PKNAME,MAJ:MIN,FSTYPE,MOUNTPOINTS
stat -fc %T /sys/fs/cgroup
cat /sys/fs/cgroup/cgroup.controllers
```

Cgroup 文件系统应显示 `cgroup2fs`，相关层级需要提供 `io` controller。
找到真正承载存储的设备。下面假设已经核实为 `/dev/nvme0n1`；部署时必须换成
实际设备，不能照抄：

```sh
QOS_DEVICE=/dev/nvme0n1
QOS_KNAME=$(lsblk -dn -o KNAME "$QOS_DEVICE")
lsblk -dn -o NAME,TYPE,MAJ:MIN "$QOS_DEVICE"
cat "/sys/class/block/$QOS_KNAME/queue/scheduler"
```

`[bfq]` 才表示 BFQ 已激活。这里不切换共享设备的调度器。dm、RAID 等叠加存储
必须核对完整设备映射；Guest 设备名或未经核实的文件系统设备反查结果不足以
确定宿主调度、限额对象。

<a id="service-policy"></a>

## 配置 runner/builder 父 service

orchestrator 的 `resource_listen.pools[].unit_dropins` 接收 systemd fragment
的绝对路径。同一资源池的 fragment 会复制到选择该资源池的 runner、builder
模板。

示例 `/etc/kuasar/pools/io.conf`，设备采用上面已经核实的假设：

```ini
[Service]
IOAccounting=yes
IOReadBandwidthMax=/dev/nvme0n1 50M
IOWriteBandwidthMax=/dev/nvme0n1 20M
IOReadIOPSMax=/dev/nvme0n1 1000
IOWriteIOPSMax=/dev/nvme0n1 500
```

数值仅为每个 service 实例的示例上限，不是默认值。这里 systemd 的 `M` 使用
十进制。限额计量宿主块 I/O，其请求数和字节数不同于 sandboxer 的逻辑磁盘 I/O。

可按需增加 `IOWeight=200`。它是该层级兄弟 cgroup 之间的相对权重，不是保底
带宽。BFQ group scheduling 需要内核支持且设备正在使用 BFQ。支持 BFQ 的
systemd 版本也通过 `io.bfq.weight` 应用该设置，部署时应读回验证。不同 slice
中 service 的权重，不直接定义这些 slice 彼此之间的资源份额。

最小相关 orchestrator 配置：

```yaml
resource_listen:
  enabled: true
  pools:
    - name: default
      unit_dropins:
        - /etc/kuasar/pools/io.conf
units:
  install: true
  dir: /etc/systemd/system
  runner_pools:
    - name: runner-io
      resource_pool: default
      unit: runner-io@.service
      size: 0
  builder_pools:
    - name: builder-io
      resource_pool: default
      unit: builder-io@.service
      size: 0
```

现有部署应在已有目标资源池中增加 fragment，保留其 capacity、allocatable
预算和其他 pool 条目，不要用此最小示例替换完整列表。`size: 0` 只是不维持
空闲预热实例，不代表执行容量为零。

conductor 启动时调用 `InstallUnits`，安装模板和 fragment，文件变化时 reload
systemd。示例会生成：

```text
/etc/systemd/system/runner-io@.service.d/50-kuasar-resource-pool-0000.conf
/etc/systemd/system/builder-io@.service.d/50-kuasar-resource-pool-0000.conf
```

通过现有 conductor 配置发布流程加载。`units.install: false` 时由运维流程
负责安装，程序不会读取或安装上述源 fragment。

**每个 service 实例各自获得限额。** 同一 pool 中多个实例不会自动共享一个
50 MB/s 总额度。共同 slice 的聚合限制属于另一个 cgroup 层级的部署决策。

生成的父 service 内有兄弟 `ctl` 和 `vmm` 子组。`node-ctl` 及其直接启动的
`sandbox-ctl` 位于 `ctl`，VMM 启动于 `vmm`。父 service 是两者共同的边界；
只限制 `vmm` 会漏掉 sandbox-ctl 中的 diffstore I/O。

<a id="verify-enforcement"></a>

## 检查运行中的实例

```sh
systemctl cat runner-io@.service builder-io@.service
systemctl list-units --all --no-pager \
  'runner-io@*.service' 'builder-io@*.service'
```

从输出中选择实际存在的实例，再检查属性和 cgroup：

```sh
QOS_UNIT='runner-io@<actual-run-id>.service'
systemctl show "$QOS_UNIT" \
  -p ControlGroup -p Slice -p Delegate -p IOAccounting -p IOWeight \
  -p IOReadBandwidthMax -p IOWriteBandwidthMax \
  -p IOReadIOPSMax -p IOWriteIOPSMax
QOS_CGROUP=$(systemctl show "$QOS_UNIT" -p ControlGroup --value)
test -n "$QOS_CGROUP" && test "$QOS_CGROUP" != / || exit 1
cat "/sys/fs/cgroup$QOS_CGROUP/io.max"
cat "/sys/fs/cgroup$QOS_CGROUP/io.stat"
cat "/sys/fs/cgroup$QOS_CGROUP/ctl/cgroup.procs"
cat "/sys/fs/cgroup$QOS_CGROUP/vmm/cgroup.procs"
```

使用 BFQ 权重时，还应检查
`/sys/fs/cgroup$QOS_CGROUP/io.bfq.weight`。核实 `io.max` 的 major:minor、
进程归属和隔离测试期间的计量增量，不能只凭 fragment 存在判断生效。
`io.max` 允许短时 burst，不是精确的逐请求完成时间表。

普通 buffered writeback 需要文件系统支持 cgroup writeback，并按 inode
跟踪归属。内核文档列出的支持文件系统包括 ext2、ext4、btrfs、f2fs、xfs；多个
cgroup 同时写同一 inode 时，归属不一定准确。仅确认进程位于父 unit 内，不足以
证明所有关联文件系统写回均准确归入该 unit。

<a id="measure-overhead"></a>

## 测量优先级开销与限额效果

优先级提升可能增加线程交接和系统调用开销。应在选定宿主与存储上测量，不能假定
BE0 一定提高吞吐量。可选的[直接读取 benchmark](../pkg/diffstore/internal/directio/priority_bench_linux_test.go)
要求隔离的已存在文件，至少包含 4 KiB 数据，且所在文件系统支持 O_DIRECT：

```sh
SANDBOXER_DIO_BENCH_FILE=/absolute/path/to/an/isolated/data-file \
  go test ./pkg/diffstore/internal/directio -run '^$' \
  -bench '^BenchmarkIOPriorityDirectRead$' -benchtime=1000x -count=3
```

Benchmark 只读取，不创建测试文件、不切换调度器，也不清空宿主页缓存。
各 case 分别测量以下路径：

| Case | 用途 |
| --- | --- |
| `plain_pinned` | 已固定调用线程的直接读取，不经过优先级 helper。 |
| `priority_pinned` | 已固定调用线程进入优先级 helper，包含需要时的线程交接。 |
| `priority_unpinned` | 普通 goroutine 进入 helper。 |
| `already_BE0_pinned` | 已经是 BE0 的固定调用线程，可避开临时提升所需的交接。 |

记录内核、Go 版本、存储和文件系统、活动调度器、源提交、请求大小、竞争负载和缓存
条件。分别比较空闲与竞争场景。Loop device 或已缓存文件的结果只描述该测试环境；
部署吞吐量与延迟需要用实际目标设备和应用负载评估。

验证父 service 限额时，在已知时间窗口内对比 `io.stat` 增量与有效 `io.max`，同时
检查 `ctl` 和 `vmm` 进程归属。验证两者共同限额时，必须使用同一父组。`IOWeight`
验证还需要相应 cgroup 层级上的竞争兄弟组，以及支持权重的调度器。短时突发或仅有
Guest IOPS 都不足以确定宿主带宽限额已生效；保存测量结果时一并保留环境与负载输入。

[优先级实现](../pkg/diffstore/internal/directio/priority_linux.go)及其
[回归测试](../pkg/diffstore/internal/directio/priority_linux_test.go)定义优先级保留、
有界诊断和恢复失败后的线程退役。这些正确性检查与设备性能测量相互独立。

## 参考

- [Go runtime 线程停用实现（`mexit`）](https://go.dev/src/runtime/proc.go)
- [Linux I/O priorities](https://docs.kernel.org/block/ioprio.html)
- [BFQ 调度与 group support](https://docs.kernel.org/block/bfq-iosched.html)
- [Linux v6.18 mq-deadline 实现](https://github.com/torvalds/linux/blob/v6.18/block/mq-deadline.c)
- [Cgroup v2 IO 与 writeback](https://docs.kernel.org/admin-guide/cgroup-v2.html)
- [systemd resource-control](https://www.freedesktop.org/software/systemd/man/latest/systemd.resource-control.html)
- [Orchestrator 资源池字段](https://github.com/kuasar-sandbox/orchestrator/blob/main/config/resource_pools.go)
- [Orchestrator unit 安装](https://github.com/kuasar-sandbox/orchestrator/blob/main/internal/orch/units.go)

[资源控制与用量](resources_zh.md) · [Diff-COW 配置](configuration_zh.md#diff-cow-policy) · [块存储](block-storage_zh.md)
