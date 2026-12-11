[English](runtime.md) | [简体中文](runtime_zh.md)

# Runtime: start, control, capture and restore

`pkg/runtime` is the public Go entry point for owning one MicroVM; `sandbox-ctl`
adapts the same operations to a host CLI. This page follows that object's life:
prepare inputs, create a base runtime, launch a workload, execute or capture it,
and close it. It owns operation/state preconditions and coordination across the
guest, VMM, memory, disks and resource controller.

A **Sandbox E** carries the workload configuration and disk graph for a cold
start. A **Snapshot S** carries memory and VMM execution state and references its
Sandbox E. Use E to start fresh processes and S to resume captured processes;
the [artifact model](artifacts.md#artifact-model) defines their formats.

For a first standalone run, use the matching published sandboxer, Runtime and
Kernel from a selected aggregate release. Prepare a flattened workload image with
[guest-runtime](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/using-guest-runtime.md),
then render a [configuration](configuration.md#render-config). A source build is
an alternative documented in the [README](../README.md#build-and-test).
Use the [run examples](#run) to choose explicit cold start, cold start from E, or
restore from S. Follow [capture](#snapshot) with a new SandboxID to reuse a
snapshot as an independent instance. There is no separate live-fork CLI or SDK;
`snapshot --resume` and `run --restore` express that workflow.

| Task or boundary | Read here |
| --- | --- |
| Embed `StartRuntime`, `Launch`, `Start`, `Restore` and ownership | [Runtime SDK](#runtime-sdk) |
| Choose a CLI command and its result | [Operation map](#operations) |
| Run, execute, capture, restore or shut down | [Run](#run), [exec](#exec), [snapshot](#snapshot), [export](#export), [restore](#restore), [shutdown](#shutdown) |
| Cross-resource capture and host control socket | [Capture barrier](#capture-barrier), [control protocol](#control-protocol) |
| Offline assembly, reset, inspection and publication | [Artifacts](artifacts.md) |
| Disk checkpoint list/delete/GC and `Disk` APIs | [Block storage](block-storage.md#checkpoints) |
| Usage commands and resource accounting | [Resources](resources.md#usage-cli) |

Use the guides and matching artifacts from the same selected platform release.
The reader rejects the legacy `snapshot.cfg` disk-graph schema; there is no dual
reader, automatic migration or arbitrary cross-version restore guarantee. See [artifact compatibility](artifacts.md#compatibility).

<a id="operations"></a>

## Operation map

Use the command for the state you have and follow its owning contract:

| Command | Input and result | Reference |
| --- | --- | --- |
| `--version` | Installed executable → version and Git identity | `sandbox-ctl --version` |
| `run`, `run --from`, `run --restore` | Host config, E or S → one foreground runtime | [Run](#run), [restore](#restore) |
| `exec` | Running workload → guest command output and exit status | [Exec](#exec) |
| `shutdown` | Exact running SandboxID + RunID → completed systemd shutdown | [Shutdown](#shutdown) |
| `snapshot` | Running workload → local E + S | [Snapshot](#snapshot) |
| `export` | Running or retained ended disks → local E or one DiskV1 | [Export](#export) |
| `checkpoint create` | Checkpoint-enabled runtime → retained local capture | [Checkpoints](block-storage.md#checkpoints), [memory saving](#checkpoint-memory-save) |
| `checkpoint list/delete/gc` | Local checkpoint owner → version inventory or cleanup | [Block storage](block-storage.md#checkpoints) |
| `disk list/bind` | Running disk table / declared slot → inventory / bound disk | [Disk commands](configuration.md#disk-commands) |
| `publish --from` | Flattened image + configuration → runnable E | [Assembly](artifacts.md#assemble) |
| `publish`, `upload-snapshot` | Frozen E/S/Disk/checkpoint → published references | [Publication](artifacts.md#publish) |
| `reset` | Exact retained run → cold E from its current disks | [Offline reset](artifacts.md#offline-reset) |
| `usage` | Running or saved usage → lossless JSON | [Resources](resources.md#usage-cli) |
| `config` | Authoring template or YAML overlays → normalized YAML | [Configuration](configuration.md#render-config) |
| `info` | E or S → decoded artifact configuration | [Inspection](artifacts.md#inspect) |

`upload-snapshot` is a compatibility alias for `publish`. Restore uses
`run --restore`; there are no standalone `restore`, `pause`, `resume` or `stats`
subcommands. Running capture retires the source by default; choose `--resume`
when the source must continue. A memory checkpoint always retires its source.

<a id="standalone-workflow"></a>

## Complete standalone workflow

This workflow owns one VM directly. For persistent node services, application
templates and cluster placement, use the
[platform quickstart](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/quickstart.md).

Prepare absolute paths to the selected local kernel, runtime Bundle and flattened
EROFS workload image. For a new writable upper, use the built-in
`mkfs://ext4?size=1GiB` initializer; no host `truncate` or `mkfs.ext4` step is needed.
The [filesystem-source contract](configuration.md#disk-capacity) covers sizes,
the no-journal profile and externally prepared templates for other filesystem
features. An arbitrary blank raw file is still not a valid filesystem source.
The chosen workload must remain alive for exec and capture. Local operations need
the Linux/KVM privileges listed in the
[build and runtime prerequisites](../README.md#build-and-test).

1. Create the commented template and replace its example paths and workload:

   ```bash
   sandbox-ctl config --template -o sandbox.yaml
   ```

   For a fresh overlay root, set `boot.root` as below, leaving the kernel and
   runtime paths in `boot.kernel` and `boot.runtime`. Omit an overlay `base` and
   an explicit `diff` for this fresh instance:

   ```yaml
   boot:
     root:
       base: file:///absolute/path/to/app.img
       overlay:
         diff_template: mkfs://ext4?size=1GiB
   ```

   This is a fragment to merge into the template, not a second `boot` mapping.
   The template's `network: {}` starts without a NIC. If the workload needs
   networking, replace it with a TAP or connector binding supplied by the host;
   the commented examples do not create that binding. Then validate the complete file:

   ```bash
   sandbox-ctl config --config sandbox.yaml --check strict
   ```

2. Start the runtime in one terminal:

   ```bash
   sandbox-ctl run --config sandbox.yaml --sandbox-id demo-1 --tty=false
   ```

3. In another terminal, use a command that exists in the workload, then capture
   a reusable snapshot while continuing the original runtime:

   ```bash
   sandbox-ctl exec --sandbox-id demo-1 -- /bin/sh -c 'printf "guest ready\n"'
   sandbox-ctl snapshot --path-id demo-1 --output ./artifacts --resume --json
   ```

4. Project host-only restore configuration and create an independent instance:

   ```bash
   sandbox-ctl config --config sandbox.yaml --mode restore -o restore-host.yaml
   sandbox-ctl config --config restore-host.yaml --mode restore --check strict
   sandbox-ctl run --restore ./artifacts/demo-1.snapshot \
     --config restore-host.yaml --sandbox-id demo-2 --tty=false
   ```

The snapshot command reports the committed `snapshotRef` and its `sandboxRef`.
Use the returned reference if output mode or location differs from this local
alias example. Keep its dependency graph available, not just the alias. Review
current-instance network identity and writable paths before reusing host
configuration for another SandboxID. The restored instance resumes the captured
processes; it does not rerun Init or accept a replacement launch command.

To finish the example, stop each foreground `run` through its owning terminal
with Ctrl+C and wait for it to exit. Automatic ordinary diffs are removed on exit;
explicit writable paths and checkpoint storage have their separate retention
rules. Destroying a runtime does not authorize deleting shared artifacts.

### Choose the state to retain

| Goal | Recommended operation | What to verify |
| --- | --- | --- |
| Reuse application files and configuration with a fresh process | [Live `export`](#export), then `run --from` its E; use [offline assembly](artifacts.md#assemble) if the image is already prepared | Init and application startup run again; memory and external sessions are not retained. |
| Resume the captured application in another instance | `snapshot --resume`, then `run --restore` its S with a new SandboxID | The source continues; the destination needs the captured runtime identity, compatible VMM/device inputs and its own host/network bindings. |
| Keep frequent captures on the same node | Launch with `--enable-checkpoint`, then use `checkpoint create --checkpoint ID` | [Checkpoint storage](block-storage.md#checkpoints) retains local disk versions; enabling the backend alone does not change ordinary copy capture. |
| Move a retained capture to another node or shared storage | [Publish](artifacts.md#publish) the complete S/E graph and use the returned references | A local checkpoint or holder is not a portable backup; publication materializes its selected local versions. Retained published parents still need access and keys. |

Capture already freezes managed processes, drains block I/O and syncs managed
ext4 filesystems. Do not add an unconditional Guest-wide `sync` or cache-drop loop
to every capture. Applications that coordinate external state must still prepare
that state, and restore handlers must be installed before capture; see
[Guest restore notifications](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#restore-notifications).
`--drop-caches` is optional, not a filesystem consistency requirement.

A failed `--resume` capture is not a guarantee that the source remains usable.
If reattachment cannot establish ACK/MUX after the bounded retry, the owner
terminates the runtime. Inspect the operation result and owner logs before
retrying; the [failure contract](#capture-barrier) describes the remaining limits.

<a id="runtime-states"></a>

## Runtime states and operation lifetime

[`Runtime.State`](../pkg/sandbox/runtime_sdk.go) exposes the following names.
These are the runtime owner's states, distinct from Guest launch facts and node
resource-protocol states.

```mermaid
stateDiagram-v2
    [*] --> starting
    starting --> runtime_ready: StartRuntime succeeds
    runtime_ready --> launching: Launch admitted
    launching --> running: ACK, MUX and initial started fact
    starting --> closing: failure or cancellation
    runtime_ready --> closing: Close or VM exit
    launching --> closing: failure or cancellation
    running --> closing: Shutdown, Close, terminal failure or VM exit
    closing --> closed: owned work and cleanup joined
    closed --> [*]
```

Pure Launch validation can return an error while retaining `runtime_ready` for a
corrected input. Once launching starts, failure is terminal. `Stats` can observe
the ready base; `Exec`, `Snapshot` and `Export` need a running workload. `Restore`
reconstructs an existing application directly and returns the same public owner
type; it does not invoke a new cold Launch. `Wait(ctx)` only waits, while `Close`
reclaims resources and joins the retained exit result. The detailed source,
context, descriptor and callback ownership contract follows below.

<a id="runtime-sdk"></a>

## Runtime SDK and explicit cold start

The first-class Go API is [`pkg/runtime`](../pkg/runtime/runtime.go):

```go
StartRuntime(ctx, RuntimeSpec) (*Runtime, error)
(*Runtime).Launch(ctx, LaunchSpec) error
Start(ctx, SandboxSpec) (*Runtime, error)
Restore(ctx, RestoreSpec) (*Runtime, error)
```

`Start` uses `StartRuntime` followed by `Launch` and closes its internal owner if
launch fails. `Restore` reconstructs snapshot memory, CPU/device state and the
workload directly, returning the same live owner after the existing restore ACK
and MUX barrier. It never cold-boots first or requires `runtime_ready` from an
older snapshot. The CLI converts its existing config/`--from` inputs into this
SDK; cross-process administrative commands retain the local control transport.

For cold starts from a Sandbox artifact, use
[`sandbox.OpenRunSource`](../pkg/sandbox/run_source.go)(ctx, ref, storage, locations)
and `source.Apply(host, presence, config.ApplyFromOptions{...})`. Apply returns
the effective configuration and a `LaunchSpec` with a portable source baseline,
checkpoint provenance and paired Bundle selectors. It shares the CLI's source resolution,
default boot binding and presence-aware override rules without modifying host
configuration or binding the disk graph twice. Keep the source and its borrowed
storage open until `Wait` reports the runtime's exit result or `Close` completes; canceling `Wait` does
not end this borrowing. With `ReplaceBoot`,
the result keeps no source provenance or scoped selectors, so the source may be
closed immediately after Apply; the returned storage remains borrowed. These
helpers neither start a VM nor acquire checkpoint writers. Set runtime host
options, stdio and forwards separately before starting.

Pass that complete `LaunchSpec` to
`sandbox.DeriveRuntimeSpecWithOptions(ctx, cfg, sandbox.DeriveRuntimeOptions{Launch: launch, ...})`,
then use the returned shape and the same launch value with `Start`, or with
`StartRuntime` followed by `Launch`. Derivation reads disk capacities and freezes
the opened source identity, input portable boot refs and selected host boot paths;
it does not open host kernel/runtime files. `StartRuntime` resolves the target
components, and `Launch` derives a new C0 with their identities and the runtime's
selected cmdline while preserving
the source workload and disk graph. Changing source provenance or input boot refs
after Apply, or host boot paths after derivation, is rejected. Copying the returned
value preserves this binding; reconstructing public fields with
`LaunchSpecFromConfig` does not. An intact Apply result can also launch on a base
Runtime whose shape was not derived from that source. A hand-written
`PortableConfig` or `SourceBinding` without the Apply receipt still requires
matching host identities. `ReplaceBoot` uses a complete explicit cold boot graph
and derives C0 from it. The retained source record owns no additional readers,
storage or checkpoint pins.

`RuntimeSpec` contains kernel/Bundle bindings, the extra kernel cmdline, CPU/memory and resource policy,
host TAP/provider/namespace requirements, console/control settings and ordered
`RuntimeDiskSpec` entries. Each logical disk fixes its name, single/overlay
layout and logical capacities. Overlay expands to a read-only base followed by
a writable upper; single expands to one writable device. The existing minimal
virtio feature profile is fixed for all devices. No device hotplug is involved.

Cold startup first looks for kernel identity in exactly `<configured-kernel-path>.sha256`.
The sidecar is an optional readable regular file of at most 4 KiB. It contains
one 64-digit hexadecimal SHA-256 digest, or one untagged sha256sum record with
the exact configured kernel basename (`<digest>  vmlinux` or
`<digest> *vmlinux`). LF/CRLF and one final newline are accepted; extra records,
fields, paths, and malformed content fail startup. A present invalid, unreadable,
nonregular, or dangling sidecar is an error. When absent, every cold startup hashes
the raw target kernel once, including `run --from` and the source-derived SDK
path. The resulting target kernel identity is recorded in the new run's C0;
E's old kernel identity does not constrain a cold boot.
For a prepared inactive deployment version, generate the sidecar from
the final **raw** kernel, for example `sha256sum -- vmlinux > vmlinux.sha256`,
and install the pair consistently. The sidecar is trusted deployment metadata:
Sandboxer does not recompute its digest from bytes CH loads. The runtime Bundle
identity still comes from its footer. Keep version-specific kernel and sidecar
bindings stable through identity resolution and CH startup; switching a `current`
symlink alone cannot pin all pathname lookups of an in-flight startup. Use a
stable version path or coordinate the switch. No sidecar is generated or cached
by startup. Memory restore keeps the original C0 and neither opens the external
kernel nor reads its sidecar.

`LaunchSpec` owns workload root/data artifact references and writable paths,
guest IP/MTU/routes/hostname/interface, mounts, persistent and ephemeral files,
init actions, complete process configuration (including plugins, user, restart,
PID namespace and cgroup delegation), stdio, forwards and artifact access.
`LaunchSpecFromConfig` preserves the complete configuration ABI.
`Credentials` uses `ArtifactCredentials{Config, CustomerKey}` to create owned
storage without consulting or changing environment variables. Alternatively,
`Storage`, `Fetcher` and Bundle selectors are borrowed and must remain open and
unchanged until `Wait` returns the exit result or `Close` completes; canceling a
single `Wait` does not end the borrowing. SDK-created readers, storage and automatic diffs
are released by the runtime. Caller-specified diff/template paths are not
deleted; inherited cgroup and forwarding descriptors are borrowed or duplicated.
Kernel/Bundle paths and artifact inputs must remain readable and immutable for
their borrowed lifetime. TAP handoff descriptors received by the SDK are runtime-owned. A forwarding
socket path must be unused; binding fails rather than removing an existing path.

Base startup establishes unbound devices before CH boots. Their metadata is
available, but data requests promptly complete IOERR. An unbound request never
fabricates zeros, retries indefinitely or becomes a runtime-fatal storage error.
Launch prepares and validates every backend before one atomic binding-set
publication. Each segmented virtio request pins one binding view. Only after
publication does the guest assemble the workload root and switch root. COW
writeback fatal hooks, context-aware I/O, statistics and snapshot views continue
through the bound backends.

`Launch` accepts only one workload. Pure input/state validation may reject
without consuming the opportunity. Once `launching` begins, failure or
cancellation terminates the runtime; another workload cannot replace it. The
token-bound initial started fact, after the ACK/MUX barriers, commits launch
success against Close,
cancellation and CH exit. This retains existing startup readiness: it does not
prove target execve success or application health. Waiting for assignment after
`runtime_ready` is outside the launch execution timeout. Base runtimes retain
resource reservations, controller heartbeat and resource stats, but do not
report workload ready or Settled before launch.

The SDK cold-launch path waits for `launch_ack` under `launch.start_timeout`
and the operation context. Post-ACK `timeouts.app_start` is an optional overall
deadline: omitted/empty/`0` adds none; positive opts into a bound; negative/invalid
is a configuration error. Only positive values create a timer.
`DefaultAppStartDeadline` remains a deprecated zero constant and must not be
passed unconditionally to NewTimer. Socket `timeouts.app_notify` and other phase
policies retain their own semantics.

Host supplies a unique initial Launch token. Guest records pending, started,
failed or exited at the actual startup/termination boundary. The fast app_started
notification and existing Pinger's verified Pong publish the same fact to one
confirmation entry. PID presence, reachability and restore's fixed running field
are insufficient. Success requires ACK and MUX; failed/terminal facts also end
pre-ACK waiting. Old tokens are ignored, invalid states fail, and late started
cannot overwrite a terminal error.

A standalone `sandbox-ctl run` with systemd disabled, without managed readiness or checkpoint ownership
may finish a short command before initial running-state confirmation. A matching
terminal fact with the actual started PID and a successful exit is retained
even if it arrives before host-side ACK/MUX publication. Only after both
barriers open can the executable join normal VMM exit and cleanup without
emitting a ready event; a late started fact cannot overwrite that terminal
proof. Public SDK Launch/Start and managed readiness retain the running
state requirement; cancellation, missing start proof, failure, and cleanup
errors are not converted into success.

Commit checks owner/operation cancellation, Runtime state, permanent read errors
and the current fact under the existing readiness/Runtime lock order. It signals
internal completion before the user callback. Blocked callbacks cannot strand
Launch, Pinger Pause/Stop or management-connection join. Pinger only publishes a
bounded fact; callbacks run outside its tick and after notification connection
close. Success and timeout/cancel/exit retain one linearized result.

New Launch requires `initial_launch_state_v1` in runtime-ready hello before
LaunchSpec/apply. Build sandbox-init and runtime Bundle together, including any
prewarmed Guest intended for a new Launch. Missing capability fails explicitly
without a two-second fallback. Old Hosts ignore additive Guest fields. Ordinary
restore of an existing application retains restore/attach semantics and does not
consume an old token for a new Launch. Host upgrade cannot replace init inside
an existing snapshot. Primary restart retains the completed initial fact and
existing supervision/notifications.

The supported prewarm boundary is a live `runtime_ready` instance followed by
Launch. The current SDK rejects Snapshot/Export before running, and a Guest
without a workload rejects restore/attach/quiesce. Persisted prewarm-memory
restore followed by a new Launch is not an implemented API. If such a state is
provided by another lifecycle, the new Launch still requires the compatible
Guest capability; this does not make an old snapshot's init upgradeable.

Default PingFatalThreshold remains zero. Indefinite recovery can retain resources
until cancellation/Close, permanent failure or real VM exit. Positive AppStart or
explicit PingFatal selects bounded termination and cannot simultaneously promise
unlimited recovery. Portable artifacts exclude host policy; Builder retains its
outer work deadline.

Operation contexts bound startup, launch, restore, live operations and individual
waits. Canceling a successfully completed startup/launch context cannot kill the
returned runtime or invalidate later lazy reads. `Wait(ctx)` cancellation only
cancels that wait. Repeated waits observe one retained `ExitResult` after cleanup;
concurrent, idempotent `Close` reclaims the VMM through one owner,
keeping backends alive until CH exits and joining owned work before releasing
storage. The SDK installs no OS signal handlers. The CLI registers SIGTERM and
SIGINT and retains second-signal escalation. It also supplies SIGWINCH through
`stdio.Mode.WindowChanges`; the SDK consumes that channel without registering
signals. Cleanup cancels and joins idle input pumps without closing inherited
stdin. An input descriptor has one consumer while bridged.

Use [`Runtime.Shutdown` or `sandbox-ctl shutdown`](#shutdown) for normal Guest
shutdown of a systemd environment; `Close` remains the physical cleanup API.

Live `Exec`, `Snapshot`, `Export` and `Stats` call the owner directly. Exec returns
a caller-owned guest MUX connection and its negotiated stdio spec. Capture uses
the existing `ctl.Request` options and E/S output schema without CLI serialization.
Exec and capture require a running workload; resource stats also work in the
base state. No scheduling, placement or runtime pool policy is included.

The normal CLI adapter preflights known workload inputs before starting the base
runtime. A caller using the split API supplies them later:

```text
StartRuntime: validate shape and boot bindings; retain host identity facts and source ancestry
  -> reserve resources and acquire host network
  -> create memfd/UFFD, fixed unbound vhost devices and control servers
  -> spawn CH -> guest base initialization -> runtime_ready
Launch: resolve workload inputs and form complete immutable portable C0/provenance from retained host identity
  -> prepare all storage -> validate all devices -> publish bindings
  -> send launch -> assemble workload root -> switch root/configure
  -> launch_ack/MUX -> app_started/ready
Close or exit: reap CH -> drain owned services/work -> close retained resources
```

Predictable config/ref/format failures in the CLI preflight still fail before VM
side effects. Split launch necessarily resolves workload artifacts after the base
VM exists. C0 is written once when complete launch inputs are known, before the
guest consumes the workload, and remains unchanged. Launch never repeats kernel,
sidecar, or Bundle identity lookup after `runtime_ready`, even if their pathnames
change. A new Runtime resolves its own identity. For a source-derived shape,
`Start` validates the matching source/C0 before creating the VM; split `Launch`
validates the same binding before checkpoint materialization can legitimately
replace the disk graph and provenance. Rejected source inputs leave a ready base
available for a corrected `Launch`. Source cold derives C0 with the target
kernel/runtime identities and retains the effective source disk graph and
provenance. A hand-written `PortableConfig` without the Apply receipt remains
strict: its kernel ref must match the retained host kernel ref, and its runtime
must match the retained digest scheme and digest. The runtime basename is only a
lookup hint. Local `PortableConfig` without `SourceBinding` remains supported.
The CLI's explicit cold `run`, `--from`, and `--replace-boot` reuse their preflight
identity through `Start`, avoiding a second scan. Memory restore preserves the
original C0 and needs no external kernel file, sidecar, or cold-start projection.
This retained-identity rule does not permit rewriting the live runtime Bundle
pmem backing contents; its existing lifetime requirements still apply.

<a id="run"></a>

## `sandbox-ctl run`

The runtime owns `<RunRoot>/<PathID>/<SandboxID>.pid` and its process-associated POSIX lock. Cold, `--from` and restore paths acquire this identity before publishing runtime files or admitting resources; a competing launch must fail without truncating the owner PID file or deleting its RunDir. Directory cleanup completes while the identity is still held. This is execution identity, not a second resource reservation. The same-PID exec launcher remains supported; a resident task parent must not own the runtime PID file.

The three input modes are strictly separate:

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

RunRoot/BaseRoot are invocation-level roots; RunDir/BaseDir are the actual directories for this Sandbox. `SandboxID` always denotes logical identity. `PathID` is only the directory leaf shared under the two roots:

```text
pathID  = explicitly supplied PathID, otherwise SandboxID
RunDir  = RunRoot/pathID
BaseDir = BaseRoot/pathID
```

For example, a Build phase can retain a globally unique SandboxID while using a fixed private directory:

```bash
sandbox-ctl run \
  --config phase-a.yaml \
  --sandbox-id build-01-phase-a \
  --path-id a \
  --run-root /run/sandbox/builds/build-01 \
  --base-root /var/lib/sandbox/builds/build-01
```

PathID must be a nonempty, safe, single path component: neither `.` nor `..`, and containing no `/`, backslash, or NUL. It is not compared with SandboxID, and there is no PathID-to-SandboxID mapping. Default writable diffs for root/data disks reside in the PathID-derived BaseDir, but their filenames still use logical SandboxID, for example `BaseRoot/a/build-01-phase-a.overlay.diff` and `BaseRoot/a/build-01-phase-a.disk0.diff`. Cold, `--from`, and `--restore` modes use the same rule. Normal Sandbox exit cleans up only the current PathID's RunDir and owned diffs; it does not recursively remove the supplied RunRoot/BaseRoot or sibling PathIDs.

`--from` and `--restore` are mutually exclusive. Ownership of `--config` differs by mode:

- Ordinary run: a complete explicit cold configuration.
- `--from`: a host/instance overlay; E supplies the portable workload.
- `--from --replace-boot`: E supplies only non-boot portable defaults; the host configuration must supply the complete boot definition.
- `--restore`: host-only restore bindings/policy; S and its referenced E supply execution state and the portable workload.

`--config a.yaml:b.yaml` still merges files in order. `SANDBOX_CONFIG` can replace `--config`. `LoadConfigBytesWithPresence` supplies the same presence-aware rules for in-memory inputs such as config-socket.

`--from` and `--restore` support:

- Raw absolute or relative local paths.
- Scheme-qualified local tarstreams.
- `manifest://<key>`.
- `file://<bundle>@manifest:<key>`.
- Inference of a Bundle's default root key.
- Named `--ref-location name=file:///absolute/path` bindings.

Run's stdio, TTY, console, `--ready-fd`, connect forwarding, and resource parameters retain the same host control semantics in all three modes. Memory restore does not resend the cold launch specification.

<a id="run-control"></a>

### Process ownership, terminal I/O and readiness

`run` stays in the foreground and owns the VM until exit and cleanup finish.
Use a process supervisor for unattended execution. `--run-root` defaults to
`SANDBOX_RUN_ROOT` or `/run/sandbox`; `--base-root` defaults to `SANDBOX_BASE_ROOT`
or `/var/lib/sandbox`. Use the same run root and PathID in later local commands.
`--ch-binary` selects an explicit VMM; otherwise lookup uses `SANDBOX_CH_PATH`,
the sandbox-ctl executable directory, then `PATH`.

| Option | Effect |
| --- | --- |
| `--tty` / `--tty=false` | Force a terminal or pipe mode. Without either, both stdin and stdout being terminals selects TTY, unless explicit pipe options select pipe mode. Forced TTY requires both terminals and rejects pipe options. |
| `--stdin`, `--stdin-from FILE` | Enable guest stdin; pipe mode otherwise supplies `/dev/null`. A file implies enabled stdin. |
| `--stdout`, `--stderr` | Pipe-mode streams default to enabled; an explicit `false` discards that stream. |
| `--stdout-to TARGET`, `--stderr-to TARGET` | Send the guest stream to a file or its own journal target; conflicts with disabling that stream. |
| `--console off\|default\|file=PATH\|journald=TAG` | Guest kernel console; default uses host stderr. |
| `--log-to default\|journald=TAG` | Component diagnostics; default uses host stderr. See [output destinations](configuration.md#journal-output-targets) for structured fields and failure behavior. |
| `--ready-fd N` | Transfer an inherited writable descriptor `N >= 3` to the CLI for startup events; it closes after `ready`, delivery failure or cleanup. |
| `--stats-interval DURATION`, `--stats-json FILE` | Periodic lazy-I/O diagnostic logs (default `30s`, zero disables) and an optional backend/UFFD report at exit. Usage accounting has its [own command and enablement](resources.md#usage-cli). |
| `--ping-fatal-threshold N` | End the VM after N consecutive failed health pings; default zero disables this threshold. Pair it with a bounded `timeouts.ping` when a stalled reply must count as failure. |

Explicit flags override `SANDBOX_STATS_INTERVAL` and
`SANDBOX_PING_FATAL_THRESHOLD`; when neither flag nor environment value is set,
the defaults are `30s` and `0`, respectively.

For repeatable scripts, choose `--tty=false` and direct the streams explicitly.
The same terminal/pipe options apply to `exec`; console and component run logging
remain owned by `run`. An explicit `--stdin=false` conflicts with
`--stdin-from`, just as disabled output conflicts with its destination.

The readiness descriptor emits `control_ready\n`, then `ready\n`, then EOF.
`control_ready` makes the host control socket available; wait for `ready` before
workload operations. EOF before `ready` is incomplete startup notification. The
ready event confirms runtime startup barriers, not application-level health or a
new process invocation on restore. The owning `run` process continues after EOF.

Repeat `--connect LOCAL:TARGET` to expose a host-local Unix listener whose
connections make the Guest dial TARGET. LOCAL is a new socket path or an inherited
already-listening `fd=N`; TARGET is `host:port`, `/absolute/socket` or `@abstract`.
`LOCAL::TARGET` selects guest-accept mode. A path must be unused. These streams
use vsock/MUX and do not configure TAP routing or virtio-net QoS; see
[forward session semantics](guest-abi.md#forward-sessions).

Live references require `run --enable-checkpoint` and matching repeatable
`--live-from [name=]uds:/path|tcp:host:port|fd:N` inputs. The source provider must
remain available until the receiver has saved the selected content locally;
follow the [Live publication workflow](artifacts.md#live-publish).

<a id="shutdown"></a>

## `sandbox-ctl shutdown`

Use this operation to stop an active systemd environment and wait for its VM to
exit. Obtain the exact RunID from that `run` invocation's log, or provide a unique
`run --run-id` when starting it. PathID selects the socket; SandboxID and RunID
are both checked by the owner. A stale RunID cannot stop a successor instance.
The command prints no success payload and exits with code 0 after successful
retirement; errors go to stderr with a nonzero status.

`Runtime.Shutdown(ctx)` requests normal Guest shutdown and waits for the retained
exit result. Acceptance closes new workload-operation admission. Duplicate calls
share the first accepted deadline; caller cancellation stops that wait without
undoing the owner operation. ACK/EOF never substitutes for actual VMM reaping.
A freezing or committed frozen capture is rejected, so cleanup can destroy it
without implicitly thawing it.

For an active systemd environment, the Guest reports the completed environment
PID 1 Wait separately from the primary process. The owner records that terminal
fact before acknowledging it, including after S restore. An environment failure
remains a failed `ExitResult` even if CH subsequently exits with code zero. A
missing terminal fact is an observation error for natural exit and normal
`Shutdown`; the shutdown request alone cannot prove the manager's result.
Physical `Close` and committed capture-source retirement do not require Guest
execution or a final report, and do not erase an already reported failure. A
normal PID-namespace reboot may retain a real signal in the diagnostic fact;
the observed environment outcome determines success, not a fabricated primary
exit code.

The owner uses the existing effective Guest stop grace G (positive wire seconds,
otherwise 10 seconds) and internal F = 5 seconds: Guest stop gets G + F, then the
VMM fence completes by G + 2F. A shorter caller deadline narrows both stages.
The VMM timer starts before memory.high preparation or API calls, and a second
signal still escalates immediately. A forced retirement returns an error; an
unreaped process is never reported as released.

Normal Guest `Shutdown` is used only for an active systemd environment.
Direct mode preserves its existing StopUnit/physical fence; attempting the
normal Guest shutdown API on direct returns unsupported without changing the
running environment. The host-local API
`ctl.Shutdown(ctx, socket, ctl.ShutdownTarget{SandboxID, RunID})`
requires the exact execution generation. `Runtime.RunID()` exposes it; a CLI run
logs it and generates a fresh value if `--run-id` is omitted. This identity alone
does not enable disk retention. For example:

```bash
sandbox-ctl shutdown --sandbox-id demo --run-id RUN_ID --path-id demo
```

`--timeout` is a Go duration, for example `--timeout 30s`; zero uses the owner's
bound and a positive value can only shorten it. Connect, request write and
`shutdown_accepted` share a five-second bound. The accepted frame carries the
first owner's absolute same-host monotonic deadline; the client waits only until
that deadline or its own earlier deadline for `shutdown_done`. A silent or older
owner returns a bounded transport/unsupported error. Loss of the accepted frame
or caller disconnect does not cancel an accepted stop. Final response writers
are detached before the owner begins, so fast cleanup neither closes their
connection early nor waits on a shutdown waiter.

<a id="restore"></a>

## Memory restore data flow

`run --restore S` handles only genuine memory Snapshots:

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
T12 poll GET /vm.info until the restored VM is Paused
T13 /vm.resume
T14 establish restore MUX and resume original process
T15 settle balloon/resource observation
T16 start pinger, forwarder, sensor, and steady lifecycle
```

Cloud Hypervisor v51.1 binds its API socket before its CLI submits `VmRestore`,
so socket connectivity is not restore readiness. The `vm.info` Paused check is
the correctness barrier before the existing external `/vm.resume`; only the
version's structured VM-not-created response and a not-yet-listening socket are
pending conditions. `timeouts.api_ready` bounds that entire barrier, including
a connected but stalled response. `timeouts.ch_api` independently bounds the
subsequent resume response, and `timeouts.restore` bounds the guest restore ACK
and MUX establishment. A connected API socket alone is therefore insufficient
to authorize `/vm.resume`.

Restore does not:

- Read a disk graph from `snapshot.cfg`.
- Cold-start on zero memory.
- Rerun init/files/launch/plugin.
- Treat E's `config.json` as a new process-launch request.
- Update memory parents or C0 as a re-snapshot side effect.

Allowed host-only fields include the network provider/current identity, cgroup/controller, allocatable CPU/memory and resource enforcement, the actual runtime path, active diff/template, restore prefetch, and timeouts. A legacy `boot.kernel` field is accepted but ignored: the running kernel is already captured in S, so no external kernel file or sidecar is required. E's original C0 retains its kernel/runtime identities, immutable disk graph, capacity identity, `deflate_on_oom`, and network topology. See [PortableSandboxConfig](artifacts.md#portable-config).

The memory-restore preflight is also exposed as
[`restore.ResolveRuntimeBinding`](../pkg/restore/runtime.go). First inspect the
supplied `boot.runtime` file using the existing bundle-envelope checks and compare
its **digest scheme + declared footer digest** with E. The basename is a lookup
hint, so the same declared identity under a different name succeeds immediately
without a second lookup. If that file is missing, unreadable, malformed or mismatched, try
exactly one sibling: E's validated runtime basename in the supplied path's parent
directory. The directory is not selected from the default file's symlink target
or Snapshot S's location. No directory scan, download, or identical-candidate
retry is performed. Both candidates use the same check; if neither passes, retain
the encountered causes. Only when every candidate is absent or has a different
content identity does the error match `restore.ErrRuntimeIncompatible`; format,
I/O, and cancellation failures retain their own errors. Invalid ref configuration,
cancellation, and later disk/network/VM errors do not trigger runtime fallback.
The existing local-E-relative default applies when no runtime binding is supplied.
This two-candidate rule belongs to memory restore; cold startup uses its selected
host boot bindings.

Whichever candidate passes, use its absolute local path both for this invocation's
runtime binding and `pmem[0].file` in the generated `snap-state/config.json`. The
captured pmem must be the existing single runtime device with a nonempty file
field. Only that file field changes; device ID, optional size and other attributes,
`state.json`, original S/E and node defaults remain unchanged. The old absolute
path need not exist. For sibling fallback, versioned runtime files must remain immutable and available
under distinct names in the same directory. An explicit matching old-file binding
can instead use a separate version directory; see the [v1/v2 upgrade example](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/using-guest-runtime.md#node-upgrades). No full EROFS rehash or runtime copy
is added to restore. The existing `snapshot.restore.sh` verifies that the configured
runtime is selected with the same identity under a different basename, even after
the WORK-owned captured runtime and kernel files are removed and no sibling
fallback exists. It also checks the selected pmem path, unchanged source artifacts
and host inputs, guest readiness and continued execution. Resolver unit tests
cover sibling fallback with a different primary identity.

Runtime lookup and capture do not require a filename extension. Cluster runtime
inventory rules are owned by Orchestrator and do not constrain these single-node
operations. Explicit host `boot.runtime` and `boot.kernel` bindings treat
`@runtime` text as part of the local filename; snapshot metadata is parsed only
in an artifact-reference context. A portable identity still requires its original
basename and digest, and a trailing snapshot declaration is not allowed in C0.

The prepared-workspace case
[`snapshot.runtime-compat.sh`](../test/e2e/cases/snapshot.runtime-compat.sh) covers
`.erofs`, a version after `.bundle`, and ordinary `.bundle` names through capture,
restore, guest exec, another memory capture, and another restore. A random token
held only in guest memory and a progressing counter distinguish resumed execution
from a cold restart. Both restores keep the producer's Cloud Hypervisor and the
captured guest Linux. To additionally run with an actual v0.1.9 producer, prepare
`fixtures/runtime-v0.1.9-capture` under the E2E workspace with `sandbox-ctl`,
`cloud-hypervisor`, `vmlinux`, `sandbox-runtime.erofs`, a `version` file containing
`v0.1.9`, and `SHA256SUMS` covering those files. The case verifies that sealed
fixture before use and explicitly reports when it is absent; a current-product
roundtrip is not evidence of a cross-version run. For a manual test workspace,
use verified v0.1.9 products for `V019_BIN` and `V019_RUNTIME`:

```bash
fixture="$E2E_WORKSPACE/fixtures/runtime-v0.1.9-capture"
install -d "$fixture"
install -m 0755 "$V019_BIN/sandbox-ctl" "$V019_BIN/cloud-hypervisor" "$fixture/"
cp "$V019_BIN/vmlinux" "$fixture/vmlinux"
cp "$V019_RUNTIME" "$fixture/sandbox-runtime.erofs"
printf '%s\n' v0.1.9 > "$fixture/version"
(cd "$fixture" && sha256sum sandbox-ctl cloud-hypervisor vmlinux sandbox-runtime.erofs version > SHA256SUMS)
```

The native case still requires the prepared workspace's matching architecture,
image, KVM, TUN, and userfaultfd inputs. Creating the fixture does not execute or
certify the cross-version test.

After restoring S0:

```text
C0 = E0 portable config
memory parent = S0

next snapshot:
  E1 = Export(C0,current disks)
  S1 = memory self + from_refs=[S0,...] + sandbox_ref=E1
```

After an explicit cold start or cold start from E, the memory-parent list is empty. `snapshot --resume` does not silently make S1 the current parent.

<a id="exec"></a>

## `sandbox-ctl exec`

```bash
sandbox-ctl exec --path-id a --run-root /run/sandbox/builds/build-01 -- /bin/sh -c 'id'
```

Use `--cwd` for the guest working directory, repeat `--env KEY=VALUE` for
command environment entries, and use `--user` for a guest user name or
`uid[:gid]`; omitted user selects root and omitted cwd selects the guest root.
For example, when the workload contains `/bin/sh` and user 1000:

```bash
sandbox-ctl exec --path-id demo-1 --tty=false --user 1000:1000 \
  --cwd /workspace --env MODE=check -- /bin/sh -c 'id; pwd'
```

The guest command follows `--`; flags after it belong to that command. Exec
returns its exit status (128 + signal number for a signal termination), subject
to the output/transport failure rules below. [Terminal and stream options](#run-control)
apply independently to this exec session.

Local exec may use only `--path-id`. Supplying both `--sandbox-id build-01-phase-a --path-id a` still dials only `RunRoot/a/ctl.sock`; the request gains neither a SandboxID nor a consistency check. Without PathID it continues to use `RunRoot/SandboxID/ctl.sock`.

Exec creates a sibling process through the current ctl/MUX. Export and snapshot first block new exec and forwarding sessions. A failure while draining the pinger or establishing the guest control channel leaves the existing MUX and admitted sessions intact, including forwards still handshaking. Once the host attempts to write quiesce, even a lost reply requires session cleanup and guest recovery. Quiesce terminates in-flight execs. They do not automatically rerun after `--resume`. After thaw, enrolled applications finish their resume handlers on the source, or their restore handlers in each restored VM. The guest then reopens exec, forwarding, plugins, and app restart before acknowledging the host. See the [Guest lifecycle contract](https://github.com/kuasar-sandbox/guest-runtime/blob/main/docs/guest-abi.md#lifecycle-hooks). The host can publish readiness after ACK and its MUX setup without exposing a still-quiescing exec gate. Guest memory reports resume only after ACK and guest MUX setup. Failed thaw sends no ACK; failed ACK does not undo an already completed thaw, and the existing host recovery/terminal-cleanup path remains responsible. Guest `attach` is an idempotent recovery operation. The host immediately retries once when the request/ACK boundary is ambiguous; lifecycle-context cancellation controls the entire dial/ACK sequence.

Exec output reaches EOF before the guest sends `EXIT_STATUS`; there is no fixed
post-exit drain timeout. A descendant that still owns stdout/stderr can keep exec
pending after its direct child exits, until EOF or client cancellation. The host
waits for MUX completion and drains buffered output before returning. An output
copy error, an owned output file's Close error, or a MUX transport/protocol error
is reported and prevents exit 0; an already nonzero command exit code is
preserved. Normal stdin cancellation/reset during cleanup is not an output
failure. This completion contract applies to exec; the primary application's
run/attach lifecycle retains its existing cleanup policy.

Remote authorized exec uses `pkg/ctl.ServeExecTunnel(ctx, options)` in this fixed order:

```text
Authorize -> AcceptDownstream -> ReadExecRequestFrame -> AuthorizeRequest
          -> DialBackend -> write frame.Raw once -> duplex relay
```

Before request admission succeeds, the caller must not dial the backend or trigger Sandbox lifecycle changes. The first frame's JSON payload is limited to 64 KiB, plus its four-byte length prefix. It must contain one `exec_request` with strict field sets, no duplicate fields, and a nonempty `exec.argv` array. Reading waits at most 10 seconds; callers may only shorten that limit. After admission, the original frame is written exactly once without decode/re-encode. Recognized request/backend rejections expose only the sanitized `exec request rejected`; `ProxyExec` remains available only for callers with an already connected backend.

<a id="snapshot"></a>

## `sandbox-ctl snapshot`

`snapshot` captures ordinary local E+S from a running sandbox and requires
`--output`. A successful capture **retires the source runtime by default**. Set
`--resume` to continue that same run after frozen-source reads finish. Other
defaults are `--mode=local`, `--merge-ref=true`, `--drop-caches=false` and
`--timeout=0`. Capture timeout is an integer number of seconds, for example
`--timeout 30`; zero leaves the client wait unbounded. Ordinary capture creates
no checkpoint versions, including on a versioned backend.

This example uses Python 3 to extract the returned S reference before publishing
the capture to the configured Manifest store:

```bash
sandbox-ctl snapshot --path-id a --output /artifacts/capture --json > capture-result.json
SNAPSHOT_REF=$(python3 -c 'import json; print(json.load(open("capture-result.json"))["snapshotRef"])')
sandbox-ctl publish --source-dir /artifacts/capture --manifest-config manifest.yaml --json "$SNAPSHOT_REF"
```

Read the frozen source from the first command's JSON `snapshotRef`; `sandboxRef` identifies the E from that same capture. Capture JSON is `{snapshotRef,sandboxRef,removedRefs:[]}`, or `{sandboxRef,removedRefs:[]}` for E-only capture. Local references retain basenames and identity selectors; callers retain the source directory separately. The CLI uses the complete runtime pair without reopening S to infer E. JSON-mode timing diagnostics go to stderr.

`--drop-caches` and `--merge-ref` apply only to memory capture. `merge-ref=false` keeps the current working set, necessary explicit Zero, and eligible history as a separate layer; the default true merges eligible history. Disk compaction is independent. PathID selects the control socket; providing SandboxID as well does not add an identity consistency check.

Managed versions use `checkpoint create --checkpoint ID --snapshot=true` in the owner-derived directory. A memory checkpoint requires a retained frozen-memory holder and, when managed, a retirement permit. Unsupported instances fail before quiesce without synchronous fallback; memory checkpoints cannot resume. Temporary Builder phases use ordinary snapshot. The JSON result identifies the creation with `checkpointId` alongside its cold root and, for memory checkpoints, its snapshot root.

<a id="checkpoint-memory-save"></a>

### Named checkpoint memory saving

A runtime started with checkpoint support uses a frozen memory holder for
`checkpoint create --checkpoint ID --snapshot=true` with local output and without `--resume`. The ID
is shared with the disk checkpoint. Start the instance with
`--enable-checkpoint --checkpoint-mode=local|bundle` (default `local`) to fix
the format of new memory saves. Cold start and restore use the same setting.
An explicit checkpoint mode requires checkpoint support. `checkpoint create`
rejects per-operation `--mode` before capture; ordinary snapshot/export/publish
retain their own mode options.
The operation commits a small local memory
descriptor, retires CH and the ordinary runtime resources, and then returns.
The original process remains alive to save the selected memory pages. It retains
the corresponding memory reservation until the backing is released; runtime
retirement is not memory-resource release.

Restore and publication can read the frozen read-only memfd while the file is
being written. Each transfer carries the memfd and its RAM lifetime pin together
in one SCM_RIGHTS message. A reader switches to the published local carrier,
finishes in-flight reads, closes its RAM FD/mappings, and then closes the pin.
It never explicitly unlocks the shared pin. The new VM always has its own writable
memfd. File readers and acknowledgement retries retain only ordinary GC protection.

The socket lives in an exclusively created sibling of the canonical RunDir,
`RunRoot/.km-<identity-hash>-<random>/m.sock`. The short prefix does not append
PathID. The durable capture record binds its absolute directory path, device/inode,
immutable identity marker and directory lock. Normal runtime cleanup completely
removes RunDir. Holder cleanup removes only its verified generation directory;
it never visits a successor RunDir or a parent directory. Creating the sibling
requires write permission on the RunDir parent; preparation fails before commit
if that permission is absent. It does not fall back to the runtime directory.
If memory readers still pin the checkpoint, managed cleanup defers its garbage
collection and completes ordinary runtime cleanup. This does not wait for the
save or weaken reader protection; see [selective cleanup](artifacts.md#checkpoint-history).

Multiple holders may coexist for one SID. A new Pause never waits for an older
RAM release, for either Bundle or tarstream. `noWaitForPreviousMemorySave` and
`NoWaitForPreviousMemorySave` remain accepted compatibility inputs without a
previous-save gate. Restore adopts every unsettled SID obligation from the
authoritative node inventory, independent of the chosen checkpoint or branch:
Q = B + ΣRi. Each exact capture Ri is charged once in its original SourcePool;
the target pool admits new B/cache. ReservationMemory, balloon, StateSync, Guest
Capacity and startup still describe B only. The next freeze converts only B to
another Ri. Name deletion or FileReady never reduces the ledger; exact durable
RAMReleased settlement does. Historical loss does not block a successor restored
from an intact source, but any remaining RAM still requires release proof.

Receipt v2 separates the holding/adopting/active SID account header from its
prepared/held/settled capture entries. `checkpoint_memory_handoff_v2` sends a
fixed-size account ID/revision and handoff identity, not the collection in a
64 KiB frame. First acceptance charges candidate B/cache before persisting its
intent. Replay keeps that exact contract despite Ri settlement and revision
changes. Admission failure preserves old R; failed restore releases only its B.
Final Ri settlement cannot erase a pending candidate. Restart inventories every
holder's source lease/process/cgroup; settled entries retain zero-charge identity
while discovery could mistake them for active B. Empty headers retire at the SID
terminal boundary. Per-generation Abort/Release matches the exact capture and
operation; only terminal deletion checks all R. CaptureState lifecycle version 2
and the resource capability must match; old peers cannot partially adopt a set.

`Runtime.Wait` and `Close` still end ordinary runtime ownership, including
borrowed storage. A process embedding the SDK must remain alive until
`Runtime.WaitMemorySave` completes when it has produced a local checkpoint;
this also joins any final capture response before process exit, even if the
memory save finishes immediately. Executable adapters do this automatically.
`PrepareHolder` owns the read-only FD, record writer, checkpoint GC pin, RAM pin,
directory guard and local encoding job independently of the runtime's fetch
clients. Preparation consumes the FD on success or failure. A failed precommit
abort closes RAM and the service immediately; only the record writer and GC pin
may remain until the abort metadata is durable.

Ordinary capture writes local artifacts synchronously and can resume the same VM.
Memory checkpoint creation requires a holder and a matching host retirement
permit for managed runs. Unsupported hosts/controllers or an insufficient frozen
carrier budget cause an explicit error. Precommit failure rolls back and restores
the run; it never switches a named memory checkpoint to ordinary capture.

This changes the work performed before pause returns; it does not define a
latency threshold or claim durable storage at the return boundary. Background
write failures retain RAM and retry. A committed capture is never rolled back
because its caller disconnected. A retirement publication or resource-confirmation
failure returns an error within the control operation's cleanup budget while
the committed holder continues in the background. An uncommitted abort closes
its provisional memory FD even if its metadata publication needs a retry.
Normal completion and `RecoverMemoryRelease` both require an exclusive lock on
the original record-bound RAM-pin inode and nonce after all producer, reader and queued
SCM_RIGHTS references close. The recovery helper additionally requires exact
producer exit and the existing stable record-writer lock. An uncommitted
preparation can then become Aborted, without claiming runtime retirement or
RAMReleased; ordinary execution ownership still follows its existing cleanup.
Publishing RAMReleased additionally requires a committed, retired runtime.
Committed captures whose runtime retirement is unconfirmed retain their existing
fenced deletion/reset boundary. Missing/replaced proof inodes, unknown process identity and corrupt
records cannot authorize release; neither recovery nor explicit discard creates
a replacement proof. Resource settlement consumes the published RAMReleased fact. Capture records and
stable proof locks remain until terminal BaseDir deletion, including aborted
preparations, so graph GC cannot remove an outstanding resource-acknowledgement
proof. Only these small metadata files accumulate with capture count; unreferenced
payloads and map/carrier files are still collected.

RAMReleased is independent of FileReady. A committed, retired capture with
RAMReleased and no FileReady is a lost snapshot, never an automatically invented
payload or Discarded operation. Restore/publication of that source reports an
explicit error. A published file remains usable after producer death, and active
readers can switch without receiving an acknowledgement from the old process.
Before downgrading, finish pending saves and
publish local descriptors as ordinary portable snapshots. Old readers do not
understand the local descriptor profile.

<a id="export"></a>

## `sandbox-ctl export`

Live export captures ordinary E without memory. `--disk NAME` captures only the matching bound data disk in `boot.disks[]`; `root` is not an implicit root-disk alias. The selected disk must have a supported block/non-overlay layout. Unbound slots fail explicitly.

```bash
sandbox-ctl export --path-id a --output /artifacts/e --resume=true --json
sandbox-ctl export --path-id a --disk work --output /artifacts/disk --json
sandbox-ctl export --state-dir /var/lib/sandbox/a/checkpoint --run-id RUN_ID --output /artifacts/ended --json
```

Defaults are `mode=local` and `resume=false`. A successful running export,
including `--disk`, **retires the whole source runtime** unless `--resume` is
set. Ordinary output requires a directory and creates no named versions.
Whole-machine `--json` reports `sandboxRef` and `removedRefs`; single-disk output
is the complete DiskV1 JSON even without `--json`, up to 1 MiB, returned through
a result-file locator without enlarging ordinary control frames. See the
[output shapes and reference report](artifacts.md#publication-report) before
passing a result to another command. Capture timeout uses integer seconds.

Ended export reads the exact retained run after its owner releases the directory lock. Both `state-dir` and `run-id` are required; running-instance selectors, resume and wait options are invalid. Ordinary and versioned retained DIFFs are supported. It never starts a VM, calls Reset, creates versions, or substitutes a template or old checkpoint. Complete E preserves the disk table and empty slots; single-disk capture reads only its selected dependencies.

Live capture uses the runtime's storage, key and reference bindings. Ended export accepts explicit `--manifest-config` and `--ref-location`. Live timeout bounds only the client wait. Frozen-source publication and image assembly use [publish](artifacts.md#assemble).

<a id="capture-barrier"></a>

## Freeze sequence and failure recovery

Predictable preflight work completes before guest freeze:

```text
T0 output/Manifest/local-crypto/ref/Bundle/merge/config/source preflight
   Close usage admission and break Gauge continuity before the resource barrier.
T1 enter MemoryController/Budget mutation barrier
T2 lock and lift/drain memory.high
T3 pause pinger and gate new exec/forward; guest drains admitted sessions and
   waits for lifecycle subscribers and (in systemd mode) sandbox-quiesce.target.
   Close the guest MUX, drain mem_report, freeze the app and sync filesystems.
   The guest checks that acknowledged processes and their connections survived
   until freeze. On quiesced + EOF, the host joins residual exec/forward handlers.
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

Snapshot continues within the same T4 freeze:

```text
T8  CH /vm.snapshot -> config.json/state.json
T9  scan/capture memory self
T10 build S(snapshot.cfg.sandbox_ref=E, from_refs=memory parents)
T11 commit S last
T12 destroy, or --resume full recovery
```

Export never drops caches, invokes `/vm.snapshot`, or reads CH snapshot files or memfd. Snapshot reads disks once, rather than capturing them once for E and a second time through an old disk path.

Disk SnapshotView is stable only while the backend is quiesced. V1 keeps the VM paused throughout sink reads; the VM cannot resume while the sink continues reading that view.

Failure semantics:

- Data artifacts/E can remain as content-addressed orphans. Reclamation belongs to the owning storage/retention policy; sandboxer does not promise automatic graph-aware collection of local output or a shared location.
- The root alias is committed only after E or S succeeds.
- `--resume` recovery after success or failure follows backend → CH → MUX → pinger/forward → app → resource barrier.
- With an ambiguous attach ACK, the host retries the idempotent operation once. If it still cannot establish MUX, capture becomes a terminal failure. While retaining memory/`memory.high` guards, the host requests VMM shutdown and uses bounded SIGTERM/SIGKILL fallback. It does not leave a VM that accepts new requests while the guest remains frozen.
- Default destruction also waits for CH exit. Failed or timed-out `/vmm.shutdown` falls back to bounded SIGTERM/SIGKILL before lifecycle guards are released.
- C0, active diffs, and the live lower graph remain unchanged.
- Local capture uses same-directory temporary files and cleans failed partial output. Named-location publication has its separate ownership-checked cleanup rules in [Local tarstream and crypto](artifacts.md#artifact-publication).

For successful destroy-mode snapshot/export, the ctl owner first completes the framed response write, then starts VMM shutdown; a fixed sleep is not a delivery barrier. Only that final write has a five-second bound. A disconnected or non-reading caller still releases the committed capture into normal teardown after the write fails; the CLI must report the transport error, not infer success from files. Capture itself has no new deadline. The in-process `Response.AfterWrite` continuation is not serialized; `ctl.Server` invokes it after write completion or failure, and direct handler callers own the same obligation. The continuation starts destruction at most once, retaining the Budget and `memory.high` lifecycle guards until the existing bounded CH-exit procedure completes. `--resume` and capture-error recovery keep their existing behavior.

<a id="disk-capture"></a>

## Disk commits under the common freeze

Quiesce waits for in-flight block requests to leave and prevents new ones. All data/root views are read within the same quiesce window. Recovery makes backends serviceable before resuming CH and guest connections, avoiding permanent blocking of block requests after VM resume.

Named disk capture first waits for every disk's template `WaitReady`, before
pausing CH and freezing the backends. Under that common freeze, each disk drains
admitted cache writes, waits for final `Materialized` publication (including the
initial Sync/rename), and registers the requested ID. Only after all disks
succeed does capture emit the zero-payload E and commit the operation root: E for
export, or S after memory capture for snapshot. The writer/materializer can finish
while frontend admission is frozen, avoiding a drain/materialization deadlock.

Before the root Commit is attempted, failure deletes versions known to have been
created by that attempt and follows normal capture recovery. Once Commit is
attempted, its outcome may be uncertain: subsequent Commit, Close, Resume, or
response errors retain the disk versions conservatively. Existing artifacts and
the running baseline are not rolled back to a historical root. An interrupted
capture may leave visible versions; list and delete their exact identities, and
use a new capture ID when retrying. A client transport error alone does not prove
that no artifact or version was committed.

<a id="control-protocol"></a>

## `ctl.sock` protocol

The socket is always `RunRoot/PathID/ctl.sock`; omitted PathID defaults to SandboxID. PathID is a host-side locator and does not enter the wire request.

Snapshot and export use distinct request types:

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

Large delete requests use `checkpoint_delete_stream_request_v2` with the exact
JSON byte count, followed by `checkpoint_delete_ready_v2`, bounded
`checkpoint_delete_chunk_v2` frames and `checkpoint_delete_commit_v2`. The owner
invokes deletion only after receiving the complete original request and explicit
commit. Every frame retains the 64 KiB limit; the complete `retain` graph is never
split into independently deletable subsets. Incomplete input has no deletion
effect. Both the selected references and source inputs stay fixed across batches.

Named captures use the dedicated checkpoint request types and a nonempty
`checkpoint_id`. They reuse the existing capture responses and output fields;
they do not negotiate support by adding a field to an ordinary capture request.
An unsupported owner reports `code: "checkpoint_unsupported"`; the client also
recognizes an older server's unknown-type reply for these two capture types.
Neither case silently falls back to a disk-copy capture.

For a managed capture, add a fresh `checkpoint_id` to `capture_state_query`
along with the exact `sandbox_id`, `instance_id`, and `run_id`. The owner echoes
all four identifiers. The `runtime_outcome` is `recovering` while the handler
runs. Once cleanup releases the capture gate, `unchanged` confirms the attempt
stopped before quiesce dispatch and `recovered` confirms successful reattach.
A retiring runtime reports `terminating`. Only the latest attempt is tracked
in memory. Treat `unknown`, an identity mismatch, or a missing outcome on an
older peer as inconclusive. This query skips historical memory saves and
provides no checkpoint commit or RAM release guarantee.

A list chunk contains at most 128 exact `{diff_id,id}` or `{memory_id,id}` references in
`checkpoints`; the final frame carries `checkpoint_count`, including zero for an
empty list. EOF without the final matching count is an incomplete list, not a
successful prefix. Delete requests contain the already selected
`checkpoint_refs` in batches of at most 128. Cleanup forwarding also supplies
`checkpoint_owner`, checked against the live owner's token; this route does not
grant ownership to explicit offline management. Retries retain the same exact
reference set after partial progress.

V2 Delete requires `checkpoint_sources` with the complete additional `retain`
set. Explicit `[]` is known empty; omitted/null is rejected. The caller keeps its
external registry fence and the runtime adds its roots. An old management peer's
unknown-type reply fails explicitly, never as partial success.

The sole reaper ends live resource observations as soon as `waitid(WEXITED|WNOWAIT)` confirms VMM exit, before the existing final usage sample and `cmd.Wait`. The same exit notification applies when usage is disabled, without adding samples or changing stop/save behavior. During exit, only effective specification fields remain; an exited VMM receives no fresh host observation timestamp.

Export is not `snapshot_request{memory:false}`. Requests execute in the run process, reusing its lifecycle barrier, guest/MUX gate, CH API socket, and live vhost SnapshotView.

Usage reads the owner's existing `usage.Snapshot`/`usage.Record` or confirmed
file history. It has no sampling/save side effect and does not acquire the
capture or CH mutation barrier. Only its response has a separate 1 MiB JSON
bound; ordinary ctl framing and limits remain unchanged.

The reader rejects missing or invalid required specifications: CPU capacity and allocatable must be positive, allocatable cannot exceed capacity, and memory capacity/headroom must be positive with headroom no greater than capacity. These checks do not reject a valid zero host counter.

`resource_stats_request` is a separate narrow read. The shared cold/from/restore
runtime returns its effective capacity CPU, allocatable CPU, capacity memory
and allocatable memory headroom. These are the values used to configure that
run, including host overrides. Allocatable CPU selects relative `cpu.weight`,
not a fractional-core quota or unconditional performance guarantee. Headroom
is `resources.allocatable.memory`, not the current Budget, Guest free memory
or the node reservation. The node controller remains the authority for the
reservation; it is not guessed in this response.

For a live VMM with a configured cgroup, the same pinned cgroup descriptor is
used for `memory.current` and `cpu.stat.usage_usec`. The response's
`memory_used` and `cpu_usage_usec` retain unsigned integers as decimal strings;
the conductor HTTP adapter expresses CPU in seconds. The read excludes the
host ctl process and does not add Guest CPU, subtract inactive file/balloon
memory, or clip VMM memory to Guest capacity. CPU is the current source's
cumulative value and may reset when that source is recreated. Lifecycle
cumulative accounting remains native usage.

The response includes `sandbox_id` for exact identity verification by
[`ctl.ReadResourceStats`](../pkg/ctl/resource_stats.go). Each host counter is
independently optional: missing is omitted, valid zero is present. The ctl reader
requires a timestamp exactly when at least one host counter is present.
An actual host read supplies `timestamp_unix`; specification-only reads, no cgroup and
no live VMM do not invent a host observation or timestamp. Malformed or
unreadable configured counters fail explicitly. A present `cpu.stat` without
`usage_usec` is malformed, including an empty file; it is not a missing counter.
No sampler, history, Guest
request, CH resize or controller mutation is involved. Static and dynamic
control modes use this same read path, with usage and telemetry independently
disabled. The existing ctl connection context/deadline bounds client waiting.

The real memory-budget E2E compares repeated ctl reads with the frozen VMM's
actual cgroup files, checks that the ctl process is outside that cgroup, and
verifies usage remains off and the reads do not modify resource controls.
Freezing belongs only to the test; the production reader does not freeze VMs.

Responses do not echo secret values. Remote Manifest uploads may take a long time. For local snapshot/live export, CLI `--timeout=0` leaves the ctl connection without a deadline; a positive value bounds that client's wait. Neither value sets a server-side deadline field in the wire request. Server lifecycle contexts still govern cancellable I/O, and callers must not interpret a timed-out CLI as proof that no artifact was committed. Offline image assembly uses `publish --from IMG --config CONFIG`.

<a id="sdk-validation"></a>

## Runtime SDK lifecycle validation

The prepared [launch recovery case](../test/e2e/cases/sandbox.launch-recovery.sh)
blocks selected, observed Cache requests after ACK, crosses the former two-second
window, injects partial responses and SIGKILL/connection refusal, and checks the
same VM plus exact ordinary-read bytes after recovery. It uses ordinary Store
and Cache services, independent of service drain or retained listeners.
The [cgroup case](../test/e2e/cases/sandbox.cgroup.sh) checks the initial fact
before and after a real primary restart; [restore](../test/e2e/cases/snapshot.restore.sh)
checks the original token/state across an ordinary snapshot restore.
The opt-in [SDK KVM test](../pkg/runtime/kvm_test.go) checks live runtime_ready,
rejected prewarm capture/reattach, then a successful initial Launch. Record actual
Host/init revisions and Bundle digests for old/new version tests; a local run is
separate from trusted CI and from published artifact rollout.

The initial-state regressions in [runtime_initial_launch_test.go](../pkg/sandbox/runtime_initial_launch_test.go)
hold a real child after ACK across the old two-second window, drop app_started,
and confirm the same Launch through Pong. They cover old tokens, terminal and
protocol errors, and concurrent confirmations. Guest/Pinger tests verify coherent
snapshots and EOF/Pause/Stop barriers. These are protocol/subprocess evidence,
not real Guest kernel or trusted CI acceptance.


Run ordinary tests with `go test ./... -skip=^TestRace`; use the
[explicit race-case selector](../CONTRIBUTING.md#explicit-race-cases) for marked
concurrency tests. The SDK regressions in
[`runtime_sdk_test.go`](../pkg/sandbox/runtime_sdk_test.go) use real child processes
and Unix sockets to check ownership, base/launch gates, cancellation, concurrent
Close, retained Wait, failed launch/stdio, late artifact reads, and disk payload
boundaries. [`runtime_app_start_test.go`](../pkg/sandbox/runtime_app_start_test.go)
checks delayed post-ACK notifications independently of socket deadlines, the
application-start budget, operation cancellation, and failed-launch cleanup.
These tests do not boot a Guest kernel. The vhost binding tests exercise
unbound IOERR, atomic publication and in-flight segmented requests; guest socket
tests exercise base ping/shutdown and rejection of workload-only operations.

Real VM acceptance requires a matching rebuilt sandbox-init/runtime Bundle,
patched Cloud Hypervisor, kernel, root privileges, `/dev/kvm`, prepared binaries
and E2E image. Run the prepared owner cases `sandbox.launch`, `sandbox.stdio`,
`sandbox.disks`, `sandbox.diff-template`, `sandbox.encrypted-diff`,
`sandbox.memory-budget`, `snapshot.capture`, `snapshot.restore`,
`snapshot.restore-config`, `snapshot.disks`, `snapshot.encrypted-diff` and
`snapshot.read-recovery`. Also exercise split SDK startup with a delayed Launch:
base pings/stats must stay live, all disks must bind together, and workload mount,
exec and capture must remain unavailable before Launch. Restore a snapshot created
by the previous guest implementation to check that restore needs no cold hello.
An absent KVM or prepared-product prerequisite is missing validation, not success.

The opt-in [`TestKVMRuntimeLaunch`](../pkg/runtime/kvm_test.go) boots a real Guest,
checks base ping/stats during delayed Launch, rejects base exec, and cancels each
successful operation context before checking the live owner. Supply a local
configuration with `launch.placeholder: true`, matching rebuilt boot artifacts
and a private, already configured TAP if networking is enabled:

```bash
SANDBOX_SDK_KVM_CONFIG=/path/to/private-placeholder.yaml \
SANDBOX_SDK_KVM_CH="$BIN/cloud-hypervisor" \
go test ./pkg/runtime -run '^TestKVMRuntimeLaunch$' -v -count=1 -timeout=3m
```

Without these environment inputs the test explicitly skips; it does not replace
the owner snapshot/restore, disk and stdio acceptance cases above.

<a id="cold-validation"></a>

## Cold validation

Ordinary cold configuration validates at least:

- Capacity/allocatable consistency with resource mode.
- Absolute, unlocated file bindings for kernel/runtime.
- A unique network provider, and a provider for any identity fields.
- Valid root/data topology, disk names/order, and one or more disjoint mount projections per data disk.
- Active diff/template/size combinations capable of yielding a mountable filesystem.
- Consistent local/Manifest/Bundle refs and crypto policy.
- Launch/files/init/plugin/metadata limits.

<a id="source-validation"></a>

## `run --from` and restore validation

Both modes strictly parse the logical artifact and canonical configuration before checking host ownership. `--from` permits persistent-workload overrides; restore rejects all cold-only fields. The CLI validates boot bindings, network topology/provider, disk count/names/topology, and active-diff bindings before external lifecycle side effects, according to the selected mode.

Cold `--from` uses the target kernel/runtime and creates a new C0 while preserving the source disk graph. All cold paths, including `--replace-boot`, use a valid target kernel sidecar or, when absent, one raw kernel hash; runtime identity comes from the target Bundle footer. Memory restore keeps the original C0, does not require or inspect an external kernel, and selects a runtime whose digest scheme and digest match C0. See the [kernel identity contract](#runtime-sdk) and [PortableSandboxConfig](artifacts.md#portable-config).

<a id="cli-validation"></a>

## CLI mutual exclusion

- Ordinary snapshot/export requires `--output` and accepts no upload or checkpoint-creation options.
- Checkpoint create defaults to no memory; memory policy requires `snapshot=true`, and every checkpoint create rejects mode. Select the instance format with `run --enable-checkpoint --checkpoint-mode=local|bundle`.
- Publish accepts frozen sources only; `--output` and `--to-ref-location` are exclusive. Assembly uses `--from` and `--config`.
- Irrelevant options are rejected before I/O even when explicitly false, empty or equal to their default.

- `run --from` and `--restore` are mutually exclusive.
- `run --replace-boot` is allowed only with `--from`, requires host configuration, and rejects `--restore`.
- Snapshot has no memory toggle.
- For `exec`, use `--` to separate host flags from the guest command. `--proxy` selects remote mode, which ignores `--sandbox-id`, `--path-id` and `--run-root`; without it, `--sandbox-id` or `--path-id` is required. `--proxy-header` requires `--proxy`.

<a id="failures"></a>

## Failure contract

- Errors provide field/entry/ref/disk-index context without printing inline file/env values, customer keys, or plaintext digests.
- Local crypto errors retain protected presentation.
- ZIP/path-traversal/symlink/regular-file checks fail closed.
- Remote I/O receives operation contexts; cancellation follows the owning I/O implementation and is not proof of rollback of already committed objects.
- Streams, fetchers, and Bundle readers share explicit close ownership; failure cleanup must not leak fds, mappings, or goroutines.
- Any post-freeze failure must recover app, CH/backends/MUX/pinger/forwarding and release resource locks. If MUX recovery can no longer be established, CH must be terminated while locks remain held and the capture gate becomes terminal.
- Successful operation-root publication is the commit point, followed by the semantic alias for local output. Named locations have no alias. Orphan dependencies do not constitute success.

<a id="read-recovery"></a>

## Synchronous source read recovery

`sandboxer` owns synchronous retry above `fetch.Stream` and `sparse.Run`. The same policy applies to file, Manifest Bundle, cache and Store sources. `accelerator` performs one business read attempt and preserves the error chain; a subsequent invocation can recover using the same selected source.

A required runtime read keeps its original request, buffer and inflight ownership while it waits. A temporary failure does not complete a Guest disk request or populate a missing memory page. When a required read cannot recover, the VM owner terminates the whole CH process and sandbox, preserving the first read cause.

The behavior applies to cold start, including `run --from manifest://...`, memory restore and subsequent disk/memory reads. Read-only artifact opening and metadata inspection use the same helper. Invalid command arguments return an error to their caller. A management input error or optional prefetch failure is not a runtime fatal notification.

There is no additional command, retry-count argument or recovery mode. An operation can be ended by its existing context or sandbox shutdown. A source outage may delay readiness, exec, or snapshot drain because those operations can need the unavailable data.

Backoff is internal: start at 10 ms, double after each failed attempt, cap at 1 s, and sample each actual wait uniformly from 50% through 100% of that step. Waits observe the operation context. There is no attempt-count or cumulative-time exhaustion that turns a pending read into Guest IOErr.

Backend socket/RPC deadlines still bound individual attempts. An internal backend cancellation or timeout does not end an otherwise live operation. Existing configured health policy remains independent; read recovery does not suppress health checks, restart services or select another endpoint. Customer keys remain fixed for each `ProcessStorage`, including the first key-resolution error.

`internal/readretry` returns terminal causes; it does not kill processes. Unknown access errors are conservatively retried. `accelerator/pkg/readerr` exposes a minimal `Retryable() bool` marker and `Unwrap`. Explicit permanent reasons include validated geometry, malformed complete frames, immutable object absence at a required lookup, and confirmed content/format/authentication failures. Custom decryptors and transport failures retain their actual cause rather than being classified solely by an operation name.

Each attempt may overwrite the same buffer, but later attempts read the full requested range again. Partial responses are not spliced. Parallel backend reads join all workers before returning; a derived cancellation cannot hide an original or later permanent cause. A legal complete read accompanied by ordinary EOF retains its normal contract. Terminal wrappers around EOF or EAGAIN are checked before compatibility or zero-fill branches.

Read-only coverage includes location-source verification, EROFS build-prefix probing and merge-parent sparse metadata. They retry individual source reads, without replaying publication or capture writes. Merge/seeker adapters and Ext4 validation preserve a terminal error even if its attempt filled the requested buffer. ZIP metadata parsing retains the source's first terminal error for that parse, because library helpers can otherwise discard a full read's error. Artifact format detection stops on that cause; missing source data is not treated as an absent optional image configuration. Ordinary format detection and optional configuration absence keep their existing behavior.

Lazy process Fetcher initialization, referenced Bundle resolution and Bundle Chunk-index preparation cache only successful results. Failed or canceled initialization leaves later calls able to try again. Closing an owner prevents initialization or resource publication from resurrecting it. Once a Manifest source is selected, a failed data read stays with that source.

The healthy retry helper allocates no timer and starts no goroutine. A failed synchronous read owns one reusable timer and its existing request/buffer. Backoff is bounded per wait, while the operation may remain pending indefinitely. Connection capacity includes idle, borrowed and dialing connections; bounded maintenance workers cannot grow with outage duration. Validation covers healthy-path allocation/latency comparisons and outage resource checks; these do not constitute a separate performance certification.

The backend marker contract remains in [Accelerator read errors](https://github.com/kuasar-sandbox/accelerator/blob/main/docs/artifacts.md#read-errors-random-access-and-recovery).

<a id="outage-diagnosis"></a>

### Operational diagnosis during a sustained source outage

The [management timeout example](../examples/timeouts-production.yaml) does not
set an overall lazy-read retry budget. Check whether the operation context is
still live and correlate backend diagnostics with owner cancellation/health events.
Retryable attempt errors are not retained by the retry helper: cancellation
returns the context cause, not the preceding timeout. A separately reported
permanent read cause can identify a fatal read; cancellation alone cannot identify
the source failure. A pending request
still owns its buffer and inflight slot, so a blocked guest or snapshot drain is
not evidence that data has been replaced with zeros or capture has succeeded.

1. Record the affected source/ref, time window, available backend errors and any
   separately reported permanent cause without logging customer keys.
   Check the selected cache/store listener, origin accessibility, generation read
   list and credentials from the same node. A selected cache is not automatically
   bypassed after a data error. Diagnose missing immutable objects or failed
   authentication/integrity separately from temporary transport failure.
2. Restore the original source service/access while preserving artifacts and
   keys; observe completion of the original request and guest progress. Do not
   replay publication writes, delete parents or restart a shared store blindly.
3. If service cannot be recovered within your operational SLO, stop new admission
   and use the runtime owner's supported cancellation/stop path. Confirm CH and
   inflight work have terminated before replacement. Capture may fail while
   draining; a failed pause is not a durable checkpoint.
4. Resume only from a previously successful, complete artifact on an eligible
   node, then check application state and reads beyond the warm working set.
   Clean up failed-run resources through their owner; retain source artifacts and
   logs until recovery is verified. These steps do not recover uncaptured memory.

<a id="fatal-ownership"></a>

### Fatal ownership and capture

The worker reports a required read fatal before releasing inflight ownership; a later queue stop cannot suppress a permanent cause already returned by the backend. `ServeAndWait` records the first cause, cancels related waits and PostSpawn/handshake work, and directly kills CH. The existing sole `cmd.Wait` owns reaping and output draining. A worker never synchronously waits for its own cleanup. Ready commitment and fatal recording share one lock, so a recorded fatal prevents any new Ready transition. Delivery of an already committed Ready event runs outside that lock; a blocked notifier cannot delay fatal cancellation or CH termination.

Snapshot/export retain their freeze, drain and consistency conditions. Retries may extend the drain; inflight accounting is not reduced to pass it. Capture checks operation termination before committing and before returning success. If capture conditions cannot be met, the operation fails. Queue stop cancels waiting reads and the snapshot gate wait before join; old workers cannot write into a replacement master's memory table. UFFD queue submission also observes cancellation. Shutdown preserves reader completion before the remove flusher's final drain and then releases resources.

<a id="read-recovery-validation"></a>

## Source read recovery validation

Regression coverage includes ring/completion invariants, COW materialization, EOF/EAGAIN wrappers, backend cancellation, success-only initialization, queue/pause shutdown and real kernel REMOVE/COPY page contents. Owner E2E additionally checks CH/KVM behavior with matching component binaries, runtime image and native dependencies. An unavailable prerequisite is missing validation, not a passed test. The pinger regression orders response EOF after capture joins the admitted probe, checks that health failure remains visible, and requires a separate quiesce acknowledgment. Negative controls cover CONNECT EOF, cancellation, truncated/invalid replies and bounded drain expiry. The read-recovery case retains bounded, key-redacted runtime/error log tails on failure so a pre-quiesce ping-drain error can be distinguished from guest quiesce failure.

<a id="performance"></a>

## Performance observations

Key metrics:

- Preflight latency.
- Guest freeze-ACK latency.
- CH pause latency.
- Disk/E emission time.
- CH memory-snapshot and resident-memory emission time.
- Resume/reattach latency.
- Manifest stored/deduplicated chunks.
- UFFD fault latency and restore-ready latency.

Benchmarks separately cover local tarstream/Bundle creation, Bundle reads, sparse merging, and UFFD faults. Performance optimization must not alter Hole/Zero/Data semantics, commit order, identity-verification policy, or freeze safety.

<a id="related"></a>

## Related documentation

[Sandbox configuration reference](configuration.md) | [Sandbox and Snapshot artifacts](artifacts.md) | [Guest memory and lazy restore](memory.md) | [Block storage: devices, writable state and checkpoints](block-storage.md) | [Resource control and usage accounting](resources.md) | [Guest ABI: boot, applications and host protocols](guest-abi.md) | [VMM integration and Cloud Hypervisor patches](vmm.md)

[Component entry](../README.md) · [Native builds and patch materials](../native-deps/README.md)

<a id="checkpoint-layer-limit-errors"></a>

## Checkpoint reference-limit errors

Portable memory `from_refs` and disk parent-reference lists have bounded length. A limit failure wraps `layerlimit.ErrExceeded` for `errors.Is`; messages remain diagnostic. The ctl code is `checkpoint_layer_limit_exceeded`. If the capture lifecycle additionally proves rejection before commit, it uses `checkpoint_layer_limit_exceeded_before_commit`; decoding preserves both the limit and capture-rejection categories. No classification is based on message text.

Capture CLI and offline publish return exit status **80** for a typed reference-limit failure, or **81** for the ctl result that also proves pre-commit rejection. Status 81 permits the host to abort an uncommitted retirement intent; status 80 alone is not proof of rollback. Existing committed-record recovery takes precedence over either status. Generic failures keep their previous status. The quota of retained checkpoint names and the reference-list bound are separate; this contract does not change capture, merge or compaction policy. Upgrade the runtime, CLI and calling host together.
