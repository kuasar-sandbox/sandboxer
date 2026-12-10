[English](README.md) | [简体中文](README_zh.md)

# sandboxer/native-deps

本目录构建 `sandboxer` 运行期直接消费、但不属于 Go module 的原生产物。
当前包含 patched `cloud-hypervisor`。`vmlinux`、`envd` 和私有 systemd 安装属于
`guest-runtime/native-deps`；`librocksdb` 属于 `accelerator`。

Host 安装的 `erofs-utils` 提供 `mkfs.erofs` 及验证工具 `fsck.erofs`、`dump.erofs`；它们不是项目自行构建的 guest-runtime native 制品。

## 1. 产物

| 产物 | 来源 | 消费方 |
|---|---|---|
| `cloud-hypervisor` | Cloud Hypervisor v51.1 + `deps/ch-patches/` | `sandbox-ctl` VMM 子进程 |

输出路径:

```
native-deps/bin/<arch>/cloud-hypervisor
../bin/<arch>/cloud-hypervisor
```

顶层 `sandboxer` Makefile 会把 native-deps 输出同步到 `sandboxer/bin/<arch>/`,
使 release 包把它放在 `sandbox-ctl` 旁边,也匹配 `sandbox-ctl --ch-binary`
的默认查找路径。

## 2. 构建

使用 Linux 构建环境，并在 `PATH` 中提供 `make`、Git、tar、curl、`sha256sum`、
Cargo、rustc 和目标 C 链接器。交叉编译还需要所选 Rust 编译器支持目标架构，并提供
相应的 `aarch64-linux-gnu-gcc` 或 `x86_64-linux-gnu-gcc`。配方使用环境中的编译器，
不要求 rustup。项目 [Workbench](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/workbench/README_zh.md)
提供维护中的构建环境。

以下命令从 `sandboxer/native-deps` 目录运行。

```bash
make build
make cloud-hypervisor
make cloud-hypervisor TARGET_ARCH=aarch64
```

`make cloud-hypervisor` 流程:

1. 下载并缓存 Cloud Hypervisor pin 版本 tarball。
2. 解压到 `build/src/cloud-hypervisor`。
3. 初始化 git 基线并应用 `deps/ch-patches/*.patch`。
4. 若目标文件或材料记录不存在,用 Cargo 构建 `cloud-hypervisor`。
5. 拷贝到 `bin/<arch>/cloud-hypervisor`。

`make cloud-hypervisor` 的文件目标在输出二进制已经存在时即跳过。
`make ch-build` 直接执行构建阶段；该阶段仅在二进制、非空构建报告和链接映射均存在时
复用产物。缺少材料记录时，用匹配的源码执行 `make ch-build` 修复。修改当前源码工作区
并导出完整补丁集后，删除输出二进制或先执行 `make clean` 再重建；仅导出补丁不会使已有二进制失效。
`make clean` 删除所选 native 构建目录及整个 native `bin/`，保留补丁源码工作区与
tarball 缓存。仅在 native 目录构建后，还需从 sandboxer 根目录执行
`make cloud-hypervisor`，更新 `sandbox-ctl` 旁的副本。

若直接修改或替换 `deps/ch-patches/` 中的文件，先保留本地源码工作，再选择全新的
`CLOUD_HYPERVISOR_SRC` 目录应用并构建所选补丁集。应用阶段只比较已有提交的数量和
主题，不比较补丁正文；数量和主题不变时会继续保留旧的已应用源码。
仅执行 `make clean` 无法应用新的补丁内容。清理构建产物后，后续构建与打包均须使用
同一个新源码目录。

<a id="release-materials"></a>

### 打包与构建材料

使用组件 Makefile 从选定源码构建。`release.sh package` 使用匹配的
`bin/<arch>` 二进制,或显式指定的 `RELEASE_BIN_DIR`;只收集材料并生成 bundle,
不重新构建二进制,不重置源码或构建缓存。所选源码 checkout、依赖版本、原生
构建记录与产物应一并保留。

打包记录实际 Go 版本和生效的 module 替换。Go/module LICENSE、NOTICE 取自所选
编译器安装和匹配的 module 源码,保留嵌套路径。模块解析沿用正常 Go 缓存与路由,
下载模块的校验和须匹配二进制记录。只有明确单独采集的内部兄弟组件使用其自身
源码材料;组织命名空间本身不豁免其他模块。官方包中不受支持的第三方本地替换
需要改用带版本的 module 输入。独立构建使用 `go.mod` 的已发布版本；协同构建通过生成 Go workspace 的 `use` 条目选择已准入 sibling 模块，不修改 `go.mod`/`go.sum`。见[workspace 流程](../README_zh.md#跨仓依赖)。

许可证和声明放在 `share/licenses/<component>`。声明缺失、目录不可读或遍历不完整时收集失败。包验证检查必需文件、载荷身份及归档路径、类型和权限。下载使用 GitHub 原生资产大小和摘要。新包和 Release 不携带来源或历史测试记录、独立 `SHA256SUMS`、来源/Preview 标记。发布者使用人类说明，检查本次构建输出，并拒绝覆盖同名不同内容资产。

组件包包含 `sandbox-ctl` 和 `cloud-hypervisor`；guest PID 1 由 `guest-runtime` 交付。使用已有的
`RELEASE_*_SOURCE_DIR`、`RELEASE_*_SOURCE_SHA` 与 `RELEASE_*_VERSION`
选择匹配的 Accelerator/Connector/Guest Runtime 源码；`RELEASE_GUEST_RUNTIME_VERSION` 使用 `runtime-v...` artifact Tag。普通本地替换构建不要求远端目标 Tag。
Go VCS 记录必须匹配所选 sandboxer commit。

Cloud Hypervisor 打包使用所选预构建二进制及其源码树,默认源码位置为
`native-deps/build/src/cloud-hypervisor`;可用已有的
`RELEASE_CLOUD_HYPERVISOR_SOURCE_DIR` 或 `CLOUD_HYPERVISOR_SRC` 选择另一个
匹配位置。正常 Cargo 构建在 `native-deps/build/<arch>/cloud-hypervisor`
保留 `build-report.jsonl` 与 `link.map`。
`CLOUD_HYPERVISOR_BUILD_OUT`、`CH_BUILD_REPORT`、`CH_LINK_MAP` 可选择已有
输出及记录的位置。旧二进制没有这些记录时,用匹配源码执行正常的
`make -C native-deps ch-build` (在 sandboxer 根目录);打包本身不建立新 checkout 或重建。
构建 flag、正常 Cargo 缓存及路由继续可用。
现有报告在二进制和链接映射成功拷贝之前保持不完整,失败构建不能满足完整产物
复用条件。不新增完成标记或构建 receipt。

Python 3.11 或更新版本从实际 Cargo 构建报告和锁定的依赖图收集材料。
Registry crate 归档须匹配 `Cargo.lock` checksum;多个 registry 缓存命名空间中
允许存在相同归档,按该 checksum 选择匹配项。Git 依赖使用锁文件中的完整
commit。清单只列实际观察到的输入,包括构建期及过程宏依赖;不表示每个 crate
的代码都进入交付物。`Cargo.lock` 与构建记录只作为本地收集输入，包内保留所得许可证和声明。原生 pin 变化
需要同步更新配方与许可证收集。

Git crate 材料包含 manifest 显式声明的 `license-file`,即使文件名非标准或
位于 crate 上层的 workspace 根目录。路径须留在所选仓库内并指向已跟踪的普通
文件;收集读取锁定的 Git commit。Registry 声明取自匹配的 crate 归档。
已发布的 `vhost` crate 缺少 workspace 根许可证:补充文件取自通过 checksum
验证的 Cargo VCS 记录所指的精确 Git commit,且先将上游 package manifest 与
该 crate 的 `Cargo.toml.orig` 比较,不由移动分支选择材料。

这 3 个 vhost HTTP 请求共享 120 秒总预算. 每个请求最多执行 3 次,每次请求
限时 30 秒,仅对瞬态网络或 HTTP 失败重试. 请求诊断记录精确 URL、尝试次数、
已耗时与剩余预算. 完整材料缓存于
`$CARGO_HOME/release-materials/vhost/<crate-sha256>/<git-commit>.json`.
断网复用时重新校验仓库、完整 commit、crate checksum、各文件精确 URL、材料
checksum 和原始 manifest. 损坏或来源不符的条目使打包失败,不会静默重新下载;
部分下载不会发布缓存条目或补充许可证. Cargo 依赖下载仍使用独立的 Cargo
网络重试设置.

Crate 材料目录包含完整 Cargo 来源身份的摘要,不同 registry 或 Git commit 中
同名、同版本的包不能相互覆盖声明。Rust 版权及许可正文取自所选安装的
`share/doc/rust/COPYRIGHT-library.html`、`licenses/`,或对应的 Debian/RPM
源包声明。收集器按实际 Rust 安装选择声明。声明缺失时给出安装
提示;收集文件均为普通文件。
显式的裸 `RUSTC` 命令通过调用者的 `PATH` 解析。

匹配的 Cloud Hypervisor 链接映射选择实际使用的系统静态库及启动对象。打包使用
已安装源包身份收集版权/NOTICE 及引用的许可正文，本次构建临时对象使用匹配的 CH/Rust 声明。不同输入不得覆盖同名材料。RPM 收集检查已安装包列表
及每个同源兄弟包文件列表;即使其他兄弟包已提供有效声明,部分枚举仍算失败。
已安装包归属用于来源归类,不用于与 dpkg/RPM 文件摘要逐字节认证或共同所有者认证。

独立验证检查 bundle 载荷、许可证、命名空间、路径和权限，不需要项目/依赖 checkout、Cargo 下载或
原生构建。这些材料
服务于发行检视,不构成法律认证,也不构成对不可信 CI 候选的隔离。

## 3. Patch 开发循环

```bash
make ch-patches-apply
cd build/src/cloud-hypervisor
# 修改并提交到所属功能补丁。
cd ../../..
make ch-patches-format
make clean
make cloud-hypervisor
```

从已应用完整补丁集的源码开始：`ch-patches-apply` 在需要时获取新源码，然后应用
维护中的补丁；`ch-fetch` 单独执行只导入上游源码。`ch-patches-format` 会用完整的
`ch-patches-base..HEAD` 已提交序列替换 `deps/ch-patches/*.patch`，不导出未提交修改。
导出前检查源码目录中的 `git status`，重建前检查生成的补丁差异。应用阶段因未导出的
工作而拒绝继续时，应先保留并检查源码目录中的修改。

约定:

- patch 只覆盖平台必须改动的 CH 行为:外部 memfd memory-zone、snapshot 跳过
  user-managed memory zone、通过 unix fd 交接 uffd、balloon 对已经为空的 file-backed
  run 仅省略冗余 inode 打洞但保留逻辑释放通知、restore-safe vsock、生命周期 barrier、
  ARM 寄存器保留及适用的上游时钟/seccomp 修复。修正和测试随功能所属补丁维护，
  未来演进及移除条件记录在 CH owner 文档中。
- patch 文件按 commit 顺序落在 `deps/ch-patches/`。
- 升级 CH 版本时更新源码 pin 和校验和，选择全新的 `CLOUD_HYPERVISOR_SRC` 目录，
  导入目标源码、移植完整补丁集、构建，再运行 sandboxer 和 platform E2E。
  已有目录含 `ch-patches-base` 时 fetch 会跳过；仅改变 pin 或执行 `make clean`
  不会替换已有源码目录。
- `build/src/cloud-hypervisor` 是 patch 工作区;不要在未 format patch 前
  清理该目录。

patch 语义和设备模型详见 [cloud-hypervisor 文档](../docs/vmm_zh.md)。

## 4. 与其他 native-deps 的边界

| 所属方 | 原生制品或工具 |
| --- | --- |
| `guest-runtime/native-deps` | `vmlinux`、`envd`、私有 `systemd/` 安装 |
| Host 安装的 `erofs-utils` | `mkfs.erofs`、`fsck.erofs`、`dump.erofs` |
| `sandboxer/native-deps` | Patched `cloud-hypervisor` |
| `accelerator` | `librocksdb` |

`cloud-hypervisor` 不进入 guest runtime 镜像;它是 host 侧 VMM 子进程。
`vmlinux` 也不在本目录构建;它由 `guest-runtime` 独立发布,供 `sandbox-ctl`
通过配置引用。

## 5. 验证

原生构建后，验证本目录生成的产物：

```bash
make cloud-hypervisor
./bin/$(uname -m)/cloud-hypervisor --version
```

进一步的源码验证从 `sandboxer/` 仓库根目录运行：

```bash
make test
make test-e2e-scripts
```

产品 E2E 与源码构建检查分开执行。在已经包含这些预构建二进制的平台准备工作区中运行：

```bash
python3 "$PREPARED/test/e2e/e2e" run --workdir "$PREPARED" --suite sandbox --suite snapshot
```

真实 E2E 需要 `/dev/kvm`、guest runtime、vmlinux 和相关 TAP/network 前置条件。
平台预备工作区会运行精确的候选用例；选中用例缺少前置条件时会直接失败，不会把跳过计为成功。
发布前应在具备 KVM 的环境运行完整平台门禁。
