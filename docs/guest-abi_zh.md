[English](guest-abi.md) | [简体中文](guest-abi_zh.md)

# Guest ABI：启动、应用与 Host 协议

`guest-runtime` 维护 Guest PID 1（`sandbox-init`）、应用执行环境与 Host/Guest
通信协议。本页按使用任务定位其权威规范；沙箱宿主侧操作由 sandboxer 文档定义。
使用与所选 Runtime 制品对应的规范版本，内存恢复也须满足
[Runtime 身份与制品兼容性](artifacts_zh.md#compatibility)。

| 我正在配置或集成…… | 宿主侧入口 |
| --- | --- |
| `sandbox.yaml` 的 `init`、`launch`、plugin 和挂载 | [配置字段](configuration_zh.md#field-reference) |
| `StartRuntime`、`Launch`、`Start`、`Restore` | [Runtime SDK](runtime_zh.md#runtime-sdk) |
| `sandbox-ctl exec`、停止、捕获或恢复 VM | [Runtime 操作](runtime_zh.md#operations) |
| Host Budget 或累计资源用量 | [资源控制与 Usage](resources_zh.md) |

以下链接直接指向 [Guest ABI 完整规范](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md)。
Guest 原始观测和 Host 累计计量各有定义，集成时分别采用其所属契约。

## 准备工作负载

- <a id="runtime-prerequisites"></a>[Runtime 镜像前置条件](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#runtime-prerequisites)
- <a id="application-contract"></a>[应用契约](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#application-contract)
- <a id="launch-spec"></a>[LaunchSpec 字段](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#launch-spec)
- <a id="application-environment"></a>[应用文件系统与环境](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#application-environment)
- <a id="systemd-environments"></a>[systemd manager、executor 与启动屏障](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#systemd-environments)
- <a id="application-cgroups"></a>[用户 cgroup namespace 与 controller 拓扑](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#application-cgroups)
- <a id="lifecycle-hooks"></a>[应用 quiesce、resume 与 restore 钩子](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#lifecycle-hooks)
- <a id="restore-notifications"></a>[恢复通知](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#restore-notifications)
- <a id="stdio"></a>[应用 stdio 与 console 接线](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#stdio)
- <a id="exit"></a>[应用与环境退出语义](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#exit)
- <a id="signals"></a>[信号处理](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#signals)

## 理解 Guest 启动与监管

- <a id="goals"></a>[设计目标](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#goals)
- <a id="system-boundary"></a>[系统边界](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#system-boundary)
- <a id="guest-processes"></a>[Guest 管理与进程执行](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#guest-processes)
- <a id="non-goals"></a>[职责范围](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#non-goals)
- <a id="initialization"></a>[sandbox-init 初始化阶段](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#initialization)
- <a id="base-and-root"></a>[基础 Runtime、工作负载 root 与 switch-root](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#base-and-root)
- <a id="guest-block-discard"></a>[Guest 块设备 DISCARD](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#guest-block-discard)
- <a id="apply-and-launch"></a>[准备环境并通过内层 init 启动进程](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#apply-and-launch)
- <a id="supervision"></a>[进程监管](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#supervision)
- <a id="quiesce"></a>[Quiesce 顺序与完成条件](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#quiesce)

## 集成或诊断 Host/Guest 连接

- <a id="exec-sessions"></a>[Exec 会话](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#exec-sessions)
- <a id="forward-sessions"></a>[Connect 端口转发](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#forward-sessions)
- <a id="control-and-mux"></a>[Vsock 控制与 stdio MUX](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#control-and-mux)
- <a id="connections"></a>[连接分类](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#connections)
- <a id="channels"></a>[通道与寻址](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#channels)
- <a id="management-operations"></a>[管理操作](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#management-operations)
- <a id="management-wire"></a>[管理消息 wire format 与字段](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#management-wire)
- <a id="mux-wire"></a>[MUX 帧](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#mux-wire)
- <a id="mux-close"></a>[MUX 关闭握手](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#mux-close)
- <a id="forward-wire"></a>[转发帧格式](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#forward-wire)
- <a id="timelines"></a>[协议时序](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#timelines)
- <a id="health"></a>[Ping 健康探测](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#health)
- <a id="failures"></a>[失败与重连行为](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#failures)
- <a id="usage-observations"></a>[Guest 原始 Usage 观测](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#usage-observations)
- <a id="extensions"></a>[扩展点](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#extensions)
- <a id="related"></a>[Guest-runtime 相关文档](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi_zh.md#related)
