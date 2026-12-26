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
2. 在包含 [Sentry 入口的 guest-runtime](https://github.com/kuasar-sandbox/guest-runtime/pull/170) 执行 `make sandbox-init sandbox-runtime`，生成 EROFS 格式的 `sandbox-runtime.bundle`。由宿主配置明确指定 `boot.runtime`。恢复时保持绝对路径和内容一致。
3. 在[项目 fork](https://github.com/kuasar-sandbox/gvisor/tree/ad2f4c5204997a30d64027d90431bc44a6bf81c0/experimental/kuasar) 检出 `ad2f4c5204997a30d64027d90431bc44a6bf81c0`，运行 `bash experimental/kuasar/build.sh executor`。脚本会验证生成的 Go 源码输入。在打印的构建目录下找到 `out`，将其中的 `runsc`、相邻的 `gvisor-bin/` 辅助程序目录及 `sums` 一同部署，保持目录结构。

```bash
export SANDBOX_GVISOR_PATH=/opt/kuasar/gvisor/runsc
(cd /opt/kuasar/gvisor && sha256sum -c sums)
"$SANDBOX_GVISOR_PATH" --version
```

预期版本为 `runsc version kuasar-v1-<构建哈希>`。只使用可信的本地 checkpoint，保留能恢复存量快照的构建，直至快照退役。构建不兼容时拒绝恢复。修改执行器字段不能转换快照。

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

## 兼容范围和运行限制

- 只支持一张 overlay 根盘。将未压缩的平铺 EROFS 底图与受支持的预格式化无日志 ext4 可写层封装为 Kuasar 制品。拒绝将裸 EROFS 直接当作 E，以及宿主侧 `mkfs://` 模板。宿主通过私有 FUSE 提供定长字节对象，Sentry 关闭 DirectFS，独立解析和组装应用文件系统。底图只读映射页可回收，可写层由 DiffStore 接管。块通道收到的请求按盘计入 I/O 预算。
- `sandbox-init`、Init、插件、exec 和恢复钩子沿用运行时协议。已验证 `launch.systemd` 的 `off`、`runtime` 和选用内置管理器的 `auto`。镜像自带管理器需单独验证。保持 `boot.cmdline` 为空。只提供回环网络，暂不支持外部挂载、额外磁盘、Workspace、转发和 discard。
- 使用静态资源。省略 `resources.startup.memory` 或设为容量。压力控制器调节 `memory.high`，`memory.max` 固定为容量加运行时开销。降低目标值不保证 RSS 立即下降。分别检查 `memory.current`、内存事件与前代 Holder 占用。该路径不使用 virtio balloon 或节点控制器。
- 使用本地 `checkpoint create --snapshot=true`。磁盘和 memfd 共用提交决议，恢复时通过私有字节源读取状态和内存页。暂不支持源实例续跑、纯盘捕获、普通 snapshot/export、Live 和远端恢复。新实例改回 KVM 后仍应保留兼容的恢复环境。

## 验证

在本仓以具备所需权限的身份运行[两代恢复测试](../test/gvisor/checkpoint.sh)。`BIN` 下应有 `sandbox-ctl`、`vmlinux` 和 `sandbox-runtime.bundle`。准备含静态 BusyBox 的底图及兼容的 ext4 可写层。脚本核对进程 PID、匿名内存、共享脏映射、删除后仍保持打开的文件、磁盘写入、钩子顺序、恢复信号和执行器冲突拒绝。

```bash
BIN=/opt/kuasar/bin SYSTEMD=runtime bash test/gvisor/checkpoint.sh lower.raw upper.raw
```
