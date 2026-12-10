[English](guest-abi.md) | [简体中文](guest-abi_zh.md)

# Guest ABI: boot, applications and host protocols

`guest-runtime` owns guest PID 1 (`sandbox-init`), the application environment
and the host/guest protocols. This page locates those authoritative contracts
by task; sandboxer's guides define the host-side operations. Use the specification
matching the selected Runtime artifact. Memory restore also depends on
[runtime identity and artifact compatibility](artifacts.md#compatibility).

| I am configuring or integrating… | Host-side entry point |
| --- | --- |
| `sandbox.yaml` init, launch, plugins and mounts | [Configuration fields](configuration.md#field-reference) |
| `StartRuntime`, `Launch`, `Start`, `Restore` | [Runtime SDK](runtime.md#runtime-sdk) |
| `sandbox-ctl exec`, stopping, capturing or restoring a VM | [Runtime operations](runtime.md#operations) |
| Host Budget or cumulative resource usage | [Resource control and usage](resources.md) |

The links below go directly to the [complete Guest ABI specification](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md).
Guest raw observations and Host cumulative accounting have separate definitions;
use the contract owned by the side being integrated.

## Prepare a workload

- <a id="runtime-prerequisites"></a>[Runtime image prerequisites](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#runtime-prerequisites)
- <a id="application-contract"></a>[Application contract](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#application-contract)
- <a id="launch-spec"></a>[LaunchSpec fields](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#launch-spec)
- <a id="application-environment"></a>[Application filesystem and environment](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#application-environment)
- <a id="systemd-environments"></a>[systemd manager, executor and startup barrier](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#systemd-environments)
- <a id="application-cgroups"></a>[User cgroup namespace and controller topology](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#application-cgroups)
- <a id="lifecycle-hooks"></a>[Application quiesce, resume and restore hooks](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#lifecycle-hooks)
- <a id="restore-notifications"></a>[Restore notifications](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#restore-notifications)
- <a id="stdio"></a>[Application stdio and console wiring](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#stdio)
- <a id="exit"></a>[Application and environment exit semantics](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#exit)
- <a id="signals"></a>[Signal handling](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#signals)

## Understand guest startup and supervision

- <a id="goals"></a>[Design goals](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#goals)
- <a id="system-boundary"></a>[System boundaries](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#system-boundary)
- <a id="guest-processes"></a>[Guest management and process execution](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#guest-processes)
- <a id="non-goals"></a>[Responsibility limits](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#non-goals)
- <a id="initialization"></a>[sandbox-init initialization phases](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#initialization)
- <a id="base-and-root"></a>[Base runtime, workload root and switch-root](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#base-and-root)
- <a id="guest-block-discard"></a>[Guest block DISCARD](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#guest-block-discard)
- <a id="apply-and-launch"></a>[Prepare the environment and launch through inner init](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#apply-and-launch)
- <a id="supervision"></a>[Process supervision](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#supervision)
- <a id="quiesce"></a>[Quiesce ordering and completion](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#quiesce)

## Integrate or diagnose a host/guest connection

- <a id="exec-sessions"></a>[Exec sessions](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#exec-sessions)
- <a id="forward-sessions"></a>[Connect port forwarding](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#forward-sessions)
- <a id="control-and-mux"></a>[Vsock control and stdio MUX](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#control-and-mux)
- <a id="connections"></a>[Connection classes](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#connections)
- <a id="channels"></a>[Channels and addressing](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#channels)
- <a id="management-operations"></a>[Management operations](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#management-operations)
- <a id="management-wire"></a>[Management wire format and fields](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#management-wire)
- <a id="mux-wire"></a>[MUX frames](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#mux-wire)
- <a id="mux-close"></a>[MUX close handshake](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#mux-close)
- <a id="forward-wire"></a>[Forwarding frame format](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#forward-wire)
- <a id="timelines"></a>[Protocol timelines](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#timelines)
- <a id="health"></a>[Ping health probes](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#health)
- <a id="failures"></a>[Failure and reconnect behavior](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#failures)
- <a id="usage-observations"></a>[Raw guest usage observations](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#usage-observations)
- <a id="extensions"></a>[Extension points](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#extensions)
- <a id="related"></a>[Guest-runtime related documentation](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#related)
