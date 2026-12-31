[English](gvisor.md) | [简体中文](gvisor_zh.md)

# 在无 KVM 的 Linux amd64 主机上运行沙箱

实验性的 [gVisor 执行器](https://github.com/kuasar-sandbox/sandboxer/issues/608) 让没有嵌套虚拟化能力的普通云主机也能启动应用、按需读取磁盘并从本地内存快照恢复。执行器使用项目维护的 Sentry 和 systrap。隔离模型和 Linux 兼容范围与硬件虚拟机有差异。**要求硬件隔离时显式指定 `--executor kvm`。**

| `sandbox-ctl run` | 省略或指定 `--executor auto` | 显式指定 `kvm` 或 `gvisor` |
|---|---|---|
| 冷启动，含 `--from E` | 检查设备权限、KVM API 和创建空 VM 的能力。当前身份无法使用 KVM 时选 gVisor。 | 只运行所选执行器。 |
| `--restore S` | 读取版本 1 的 `snapshot.cfg.executor`，缺失时按 KVM 处理。 | 不一致时在打开 E 前报错。 |

探测时遇到临时故障、缺少可执行文件或启动失败都会返回错误。选定后不再切换执行器。
Go SDK 的 `Executor` 零值沿用 KVM。从 E 冷启动时先用 `sandbox.OpenRunSourceForExecutor` 打开制品，将返回的实际选择传给 `DeriveRuntimeOptions.Executor`。直接调用运行或恢复接口时显式设置 `RuntimeSpec.Executor` 或 `RestoreSpec.Executor`。

## 安装配套组件

可在单独的构建机上准备以下组件。聚合发行包未必包含实验组件。可执行文件树和 Runtime Bundle 由运维人员管理，禁止工作负载写入。

1. 在本仓执行 `make sandbox-ctl`。gVisor 路径不需要 CH。
2. 在配套的 [guest-runtime](https://github.com/kuasar-sandbox/guest-runtime/pull/178) 上执行 `make sandbox-init sandbox-runtime`。使用支持动态槽位、静态磁盘投影和[受管文件刷新](https://github.com/kuasar-sandbox/guest-runtime/pull/174)的版本，通过 `boot.runtime` 显式指定可信 EROFS 包。从 E 冷启时，内容身份相同的包可以改名。恢复内存快照时保持绝对路径和内容一致。
3. 按发布摘要校验宿主制品 `gvisor-sentry-x86_64-vX.Y.Z.tar.gz`。将三个可执行文件安装到 `bin/sandbox-ctl` 同级的 `bin/gvisor-bin/` 目录。升级和回退时一并切换 CLI 和 Sentry。

```bash
/opt/kuasar/bin/sandbox-ctl gvisor --check
```

预期输出 `kuasar-launch/1 kuasar-v1-<构建哈希>`。启动前核对 gVisor 模块路径、版本、校验和、目标平台、Go 工具链和 Sentry 构建身份，同时检查两个辅助程序可执行。纯 KVM 安装无需 Sentry 制品。

CLI 在 `cmd/sandbox-ctl` 独立模块中构建。使用 Go 1.27.5 和 `make sandbox-ctl`，Makefile 会按需创建临时工作区。使用已有开发工作区时，将本仓根目录、`cmd/sandbox-ctl` 及依赖的未发布组件一起加入。SDK 用户可用 `SANDBOX_GVISOR_PATH` 指向配套的 `sandbox-ctl`。内部子命令 `gvisor` 负责单次运行期间的启动和管理，通过私有 Unix 分组套接字报告就绪状态、交接磁盘、更新网络和请求中继。

只使用可信的本地 checkpoint。保留原配套构建和 Runtime 直至快照退役，迁移前的内存快照仍应使用原版启动器恢复。构建不兼容时拒绝恢复。修改执行器字段不能转换快照。

调用者需要 Linux amd64、seccomp、命名空间、已启用 CPU 和内存控制器的 cgroup v2、`/dev/fuse`、独立 FUSE 挂载及恢复所用的 userfaultfd 权限。提供独占的空 cgroup 或允许创建私有叶节点。运行目录应足够短，以免超过 Unix socket 路径限制。

## 运行与恢复

准备兼容的 E 和显式设置 `boot.runtime: file:///opt/kuasar/sandbox-runtime.bundle` 的宿主配置。全新 boot 定义需要提供匹配的内核制品以生成身份。Sentry 不启动 Guest Linux，E 仍保留内核身份。显式配置、E 和 S 复用[运行接口](runtime_zh.md#run)。

在第一个终端启动应用。

```bash
sandbox-ctl run --from ./app.sandbox --config host.yaml \
  --sandbox-id demo --enable-checkpoint --executor gvisor
```

在第二个终端执行命令并保存带内存的 checkpoint。

```bash
sandbox-ctl exec --path-id demo -- /bin/sh -c 'id'
sandbox-ctl checkpoint create --path-id demo --checkpoint cp1 --snapshot=true --json
```

保存成功后原运行实例退役。以实际 [checkpoint 目录](block-storage_zh.md#checkpoints) 为基准解析返回的 `snapshotRef`，将本地快照路径赋给 `SNAPSHOT`，保留已登记的全部依赖。恢复配置中指定相同的可信 Runtime Bundle。

```bash
sandbox-ctl run --restore "$SNAPSHOT" --config restore-host.yaml \
  --sandbox-id demo --enable-checkpoint
```

## 可选以太网与端口管理

[Sandboxer RFC #612](https://github.com/kuasar-sandbox/sandboxer/issues/612) 支持在回环接口之外接入一张静态 IPv4 网卡。先升级 [Connector #156](https://github.com/kuasar-sandbox/connector/pull/156) 对应的 TAPFD provider，再部署配套的 Sentry、guest-runtime 和 Sandboxer。旧 provider 无法确认裸以太网帧格式，启动会被拒绝。KVM 沿用 virtio 帧头。

```yaml
network:
  tapfd:
    exec: ["connector-ctl", "vswitch", "open-port", "sw0", "--port=3"]
  interface: eth0
  mac: "02:00:00:00:00:01"
  ip: "10.7.0.2/24"
  nexthop: "10.7.0.1"
  mtu: 1400
```

端口号按实际分配填写。也可以使用 `tapfd.socket` 配合 `tapfd.request: "VSWITCH=sw0 PORT=3"`，或将 `tapfd` 换成 `tap: tap0`，接入已创建并启用的单队列 TAP，此时必须配置 MAC。帧格式由执行器选择。MTU 取值 576～9000，需预留封装开销。端口所有者在 OPEN 前配置最终来宾 IP。provider 返回的 MAC 和 IP 必须与配置相符，省略 MAC 时由 provider 提供。DNS 继续通过文件注入。Sentry 管理网卡，sandbox-init 处理主机名。仅需回环时可省略网络配置，也可单独设置 `network.hostname`。已有 E 的网络拓扑必须匹配。此模式不支持 virtio 带宽和 PPS 限制。

SDK 通过 `RuntimeSpec.Network` 取得队列，在 `LaunchSpec.Network` 中提供三层配置。默认恢复时重新提供宿主绑定，保持来宾 MAC、IPv4 地址及前缀、下一跳和 MTU 一致。监听和本地通信状态保留，已建立的外部 TCP 连接需要应用重连。提交前中止保留原队列和已有连接。提交后等源实例完成退役再归还端口。

初始端口处于 AdminDown 时，使用 `RuntimeSpec.OnSentryNetworkReady` 和 `RestoreSpec.OnSentryNetworkReady`。回调发生在 Sentry 网络就绪后、来宾 Init 或恢复钩子前。回调需要响应取消、限制等待时间，核验当代归属并等到 SetPortUp 成功后再返回。CLI 可通过 `--sentry-network-fd N` 传入专用 Unix 流式 socketpair 的一端（N ≥ 3）。在另一端收到 `network_ready\n`，确认端口启用成功后于 30 秒内回复 `ok\n`。断开、拒绝或超时均终止目标启动。已可用的绑定可以省略握手。单独控制管理侧访问，等独立的 `--ready-fd` 输出 `ready` 再发布地址。

目标启动失败时先等目标清理。若启用回执丢失，先查询端口并核实代际归属，再由资源所有者 Detach。原快照可以重试。启用后仍可能启动失败，应用钩子应支持幂等重试。

### 换址和受管网络文件

单次内存恢复可用 `--sentry-reconfigure-network` 或 `RestoreSpec.ReconfigureSentryNetwork` 在相同网卡和 MAC 上更新 IPv4、前缀、网关与有效 MTU。提供完整目标配置，下一次快照记录新身份。换主地址前先检查已保存的套接字。支持通配 TCP、UDP 和回环，绑定具体非回环本地地址或无法判断的传输端点会阻止换址。失败后销毁目标，从原 S 重试。调用者仍须确认本代端口归属与应用发布时机。

主机名与地址变化不会自动改写文件。默认恢复保留捕获的内容。冷启时用 `ephemeral_files` 明确投射 `/etc/hosts` 和 `/etc/resolv.conf`，随后仅在内存恢复时提供以下配置。使用配套运行时的 KVM 也可使用。

```yaml
restore:
  network_files:
    hosts: "127.0.1.1 epoch-1\n"
    resolv_conf: "nameserver 192.0.2.53\n"
```

省略字段保留原内容，空字符串清空。解冻前校验原始内容和外层、执行器、主进程可见的挂载对象，原位更新并保留只读属性。缺少原始引用、内容变化、无法核对对象或旧 Guest 都会拒绝本次更新。不会重放其他文件或 Init。应用持有的解析缓存或另建的私有挂载仍需单独处理。

## 兼容范围和运行限制

- 单层可写根盘可用 `boot.root.base` 指向已有用户空间的兼容无日志 ext4，省略 overlay。空白 `mkfs://ext4` 根盘缺少启动内容。内存恢复保持原根盘拓扑。
- 根盘使用 overlay 时，下层使用外部未压缩平铺 EROFS。写层可以使用兼容的无日志 ext4，也可设置 `boot.root.overlay.diff_template: mkfs://ext4?size=64MiB`。内置生成器提供稀疏空文件系统，仅当它确实创建了新 overlay 写层时，Sentry 才初始化 `upperdir` 与 `workdir`。新写层在挂载成功后才发布到指定路径，挂载失败会释放临时写层，允许原路径重试。已有写层、外部模板和恢复盘必须能直接使用。暂不支持裸 EROFS 直接作为 E。
- 最多可配置 8 块具名静态数据盘，可混用单层 ext4 和 EROFS 加 ext4 的 overlay。用 `mounts[].type: disk` 和 `source` 指定盘名，按需填写相对路径 `subpath`。同一盘的多处投影共享文件系统和 I/O 预算。宿主仅通过私有 FUSE 提供定长字节对象，Sentry 关闭 DirectFS 并在内部组装文件系统。所有写盘和内存一起提交快照。使用配套 Guest 并开启 `usage.enabled` 后，每块受管盘只计一次逻辑占用，包含 Overlay。旧 Guest 可能返回不支持。`gvisor.cpu` 和 `gvisor.memory` 的定义见[资源计量](resources_zh.md)。
- 支持 `empty`、继承的镜像卷及 `tmpfs`，挂载选项用于 tmpfs。可通过 `--connect /run/demo.sock:127.0.0.1:49983` 将宿主 Unix 套接字转发到沙箱服务。恢复后客户端需重连。`@kuasar-` 前缀保留给管理端点。
- 使用配套 Runtime Bundle 时，每个运行中的沙箱通过一个专用中继承载 `--connect`。每条连接独立开流并连接目标。中继异常退出会断开其承载的连接，客户端重连即可建立新会话。请求不会重放。快照冻结前会排空并回收中继，回滚与恢复使用新的传输连接。旧版运行时若在首次握手返回任何字节前退出，则沿用单次转发。建议先升级 guest-runtime，再升级 Sandboxer。管理、exec、KVM 和 TAP 流量均沿用原路径。参见 [RFC #617](https://github.com/kuasar-sandbox/sandboxer/issues/617)。
- `sandbox-init`、Init、插件、exec 和恢复钩子沿用运行时协议。已验证 `launch.systemd` 的 `off`、`runtime` 和选用内置管理器的 `auto`。镜像自带管理器需单独验证。保持 `boot.cmdline` 为空。暂不支持 Orchestrator Workspace 和 NFS。
- 可省略 `resources.diff_cow.discard` 或设为 `auto`。Sentry 提交 ext4 数据块释放后，私有块桥可在写盘上丢弃完整页。大范围请求分段共用写预算。保留的快照继续引用原数据，物理空间回收取决于底层存储。暂不支持 `manual` 或 Guest 发起 FITRIM。
- 私有静态 cgroup 支持小数形式的 `allocatable.cpu`、`overhead` 及 `watermark_high`，可省略 cgroup 路径。省略 `resources.startup.memory` 或设为容量。压力控制器调节 `memory.high`，`memory.max` 固定为容量加运行时开销。降低目标值不保证 RSS 立即下降。分别检查 `memory.current`、内存事件与前代 Holder 占用。该路径不使用 virtio balloon 或节点控制器。
- 托管实例可保留当前盘组，退出后使用匹配的实例和运行标识执行 `reset`，生成可冷启动的制品。
- 使用本地 `checkpoint create --snapshot=true`。磁盘和 memfd 共用提交决议，恢复时通过私有字节源读取状态和内存页。暂不支持源实例续跑、纯盘捕获、普通 snapshot/export、Live 和远端恢复。新实例改回 KVM 后仍应保留兼容的恢复环境。

## 启动后绑定磁盘

[磁盘槽位](https://github.com/kuasar-sandbox/sandboxer/issues/625)和静态盘合计最多 8 块。启动前声明槽位及全部挂载目标。以下配置片段声明一个容量随绑定介质确定的槽位。

```yaml
boot:
  disks:
    - name: work
      slot: {}
mounts:
  - {type: disk, source: work, subpath: input, target: /input}
  - {type: disk, source: work, subpath: output, target: /output}
```

在绑定前创建内存快照，可以从同一个空槽模板恢复多个实例，各自绑定不同的磁盘。下面的命令为正在运行、路径 ID 为 `demo` 的实例创建 64 MiB 磁盘。

```bash
printf '%s\n' '{"kind":"disk","version":1,"size":67108864}' |
    sandbox-ctl disk bind --path-id demo --disk work --disk-spec -
sandbox-ctl disk list --path-id demo
```

用 `slot: {size: 64MiB}` 固定容量。每个槽位只能绑定一次。丢失确认时用同一来源重试，确认前列盘和快照会返回待确认错误。禁止换源和解绑。槽位支持单块可写、符合 Sentry 要求的 ext4 盘，暂不支持 Live 交付和分层槽位。

访问空槽返回 I/O 错误。绑定成功表示已交付介质。首次访问时 Sentry 才挂载 ext4 并投影对应目录，缺失的子目录会按需建立。无效介质在访问时报错并保留绑定。磁盘挂载后开始计量，多处投影只计一次。本地快照保留空槽、已绑未挂载、部分投影和全部挂载状态。内存快照需要配套的执行器构建和 Runtime Bundle。

完成配套检查后运行 `BIN=/opt/kuasar/bin bash test/gvisor/slots.sh`。需要静态 BusyBox、e2fsprogs 和 PyYAML。脚本在两个槽位之间插入静态盘，验证反向绑定、逐盘用量和四次内存恢复。

## 验证

设置 `GVISOR_TEST_DISKS=1` 验证 mkfs、八块混合数据盘、并发写入、多目录投影、内部挂载、回环转发与私有静态 cgroup。加上 `GVISOR_TEST_RETAIN=1` 可验证托管实例退役与 Reset 幂等性。

在本仓以具备所需权限的身份运行[两代恢复测试](../test/gvisor/checkpoint.sh)。可提前编译 `test/fixtures/gvisorexec` 和 `test/fixtures/gvisorexec/guest`，分别用 `FIXTURE` 和 `PROBE` 传入绝对路径，避免以 root 身份编译。`BIN` 下应有 `sandbox-ctl`、`gvisor-bin/`、`vmlinux` 和 `sandbox-runtime.bundle`。准备含静态 BusyBox 的底图及兼容的 ext4 可写层。脚本核对进程 PID、匿名内存、共享脏映射、删除后仍保持打开的文件、磁盘写入、钩子顺序、恢复信号和执行器冲突拒绝。

```bash
BIN=/opt/kuasar/bin SYSTEMD=runtime bash test/gvisor/checkpoint.sh lower.raw upper.raw
```

具备网络命名空间权限并安装 iproute2、nsenter 后，可设置 `GVISOR_TEST_NETWORK=1`。两次恢复都验证更换 TAP、拒绝错误 MTU、保留 TCP 监听和依赖 UDP 的恢复钩子。

在 `GVISOR_TEST_NETWORK=1` 下选择 `GVISOR_TEST_RECONFIGURE=wildcard|tcp|udp` 测试换址或绑定冲突。默认盘组可另选 `GVISOR_TEST_NETWORK_FILES=preserve|refresh|modified|overmount|legacy`，仅 legacy 需要旧 Guest。refresh 可与 wildcard 联合运行。启用 `GVISOR_TEST_EXT4_ROOT=1` 时第二个参数传入已包含用户空间的 ext4 根盘。八盘用例逐盘对照箱内 StatFS。
