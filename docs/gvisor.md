[English](gvisor.md) | [简体中文](gvisor_zh.md)

# Running without KVM on Linux amd64

The experimental [gVisor executor](https://github.com/kuasar-sandbox/sandboxer/issues/608)
runs one sandbox on a host without nested virtualization. It uses the project's
Sentry with systrap. The isolation model and Linux compatibility differ from a
hardware VM. **Require `--executor kvm` for workloads that need VM isolation.**

| `sandbox-ctl run` | Omitted or `--executor auto` | Explicit `kvm` or `gvisor` |
|---|---|---|
| Cold, including `--from E` | Check device access, KVM API and creation of an empty VM. Select gVisor if KVM is unavailable to this caller. | Run only the requested executor. |
| `--restore S` | Use V1 `snapshot.cfg.executor`. An absent field means KVM. | Reject mismatches before opening E. |

Temporary probe errors, missing executables and startup failures are terminal.
Auto never switches after startup begins. In the Go SDK an empty `Executor`
continues to require KVM. For cold E, call `sandbox.OpenRunSourceForExecutor`
before applying E and pass its resolved selection to `DeriveRuntimeOptions.Executor`.
Set `RuntimeSpec.Executor` or `RestoreSpec.Executor` explicitly when using those APIs.

## Install a compatible set

Build outside the workload host when appropriate. The aggregate release may
not include these experimental components. Keep the executable tree and runtime
image in operator-owned locations, protected from workload writes.

1. Build `make sandbox-ctl` here. The gVisor path needs no CH executable.
2. Build `make sandbox-init sandbox-runtime` from the matching
   [guest-runtime](https://github.com/kuasar-sandbox/guest-runtime/pull/178) with lazy
   disk slots, static Sentry disk projections and [managed restore files](https://github.com/kuasar-sandbox/guest-runtime/pull/174). Bind the trusted EROFS bundle through `boot.runtime`.
   E cold boot accepts a new basename with the same content identity. Keep
   the absolute binding and contents stable for memory restore.
3. Verify the selected host archive `gvisor-sentry-x86_64-vX.Y.Z.tar.gz`
   against its release digest. Install all three executables in
   `bin/gvisor-bin/` alongside `bin/sandbox-ctl`. Keep the Sentry directory
   and the CLI together when switching or rolling back a release.

```bash
/opt/kuasar/bin/sandbox-ctl gvisor --check
```

Expect `kuasar-launch/1 kuasar-v1-<build hash>`. The check compares the
gVisor module path, version and checksum, the build target, the toolchain
and the linked Sentry identity. It also checks that both native helpers
are executable. A KVM-only installation needs no Sentry files.

The CLI builds from the nested `cmd/sandbox-ctl` module. Use Go 1.27.5 and
`make sandbox-ctl`. The Makefile creates a temporary workspace when needed.
If using a development workspace, include both this checkout and its
`cmd/sandbox-ctl` module alongside any unpublished component inputs.
SDK users can set `SANDBOX_GVISOR_PATH` to a matching `sandbox-ctl`.
The internal `gvisor` command is a private launcher for one sandbox generation.
It has no standalone lifecycle API. It sends readiness, disk handoffs,
network changes and relay requests over a private Unix packet connection.

Keep the original executable set and trusted runtime available for existing
memory checkpoints. This includes the original launcher for checkpoints made
before the CLI migration. Incompatible builds reject restore. Changing the
executor field cannot convert a checkpoint.

The caller needs Linux amd64, seccomp, namespace support, cgroup v2 with CPU
and memory controls, access to `/dev/fuse`, detached FUSE mounts and userfaultfd
for recovery. Use an empty dedicated cgroup or allow creation of a private leaf.
Keep the run root short enough for Unix sockets.

## Run and restore

Start with a compatible E and a host config that explicitly sets
`boot.runtime: file:///opt/kuasar/sandbox-runtime.bundle`. Supply the matching
kernel identity for a new boot definition. E retains its kernel identity even
though Sentry does not boot a guest kernel. Explicit config, E and S share the
[run interface](runtime.md#run). In one terminal run

```bash
sandbox-ctl run --from ./app.sandbox --config host.yaml \
  --sandbox-id demo --enable-checkpoint --executor gvisor
```

In another terminal run

```bash
sandbox-ctl exec --path-id demo -- /bin/sh -c 'id'
sandbox-ctl checkpoint create --path-id demo --checkpoint cp1 --snapshot=true --json
```

Successful capture retires the original process. Resolve the returned
`snapshotRef` relative to the [checkpoint directory](block-storage.md#checkpoints)
and set `SNAPSHOT` to the local snapshot path. Retain its registered dependencies.
Use the same trusted runtime binding in the restore host config.

```bash
sandbox-ctl run --restore "$SNAPSHOT" --config restore-host.yaml \
  --sandbox-id demo --enable-checkpoint
```

## Optional Ethernet and port ownership

[Sandboxer RFC #612](https://github.com/kuasar-sandbox/sandboxer/issues/612)
adds one static IPv4 interface to loopback. Upgrade the TAPFD provider
([Connector #156](https://github.com/kuasar-sandbox/connector/pull/156))
first, then deploy the matching Sentry, guest bundle and Sandboxer. A legacy
provider cannot acknowledge raw frames. KVM keeps its virtio headers.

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

Use the port actually assigned by the switch. Alternatively specify
`tapfd.socket` with `tapfd.request: "VSWITCH=sw0 PORT=3"`, or replace
`tapfd` with `tap: tap0` for an existing, administratively up, single-queue
TAP with a configured MAC. Leave framing to the executor. Choose an MTU in
576–9000 that accounts for encapsulation. Configure the provider with the final
guest address before OPEN. Its MAC and IP must agree with the configured
values. A provider can supply an omitted MAC. DNS configuration still uses
file injection. Sentry owns the NIC, and sandbox-init handles the hostname.
For loopback only, omit the network or supply just `network.hostname`. An existing E must declare matching
network topology. Virtio bandwidth and PPS controls are unsupported.

The SDK acquires the queue using `RuntimeSpec.Network` and finishes addressing
with `LaunchSpec.Network`. By default, on restore provide a fresh binding and the same
guest MAC, IPv4 address, prefix, gateway and MTU. The snapshot retains the
listener and local socket state. Established external TCP connections must
reconnect after restore. A pre-commit abort retains the original queue and
connections. Once committed, wait for source retirement before freeing it.

For one memory restore, `--sentry-reconfigure-network` or
`RestoreSpec.ReconfigureSentryNetwork` permits a new IPv4 address, prefix,
gateway and effective MTU on the same NIC and MAC. Supply the complete
destination identity. The next checkpoint records it. Address changes
require compatible saved sockets. Wildcard TCP and UDP and loopback are
supported. Explicit non-loopback local bindings and unrecognized transports
can prevent a move. Discard a failed target and retry from the original S.
The caller still owns each port generation and application publication.

Network file contents are independent of hostname and address. Ordinary
restore keeps the captured files. With a matching host and guest, mark them
at cold launch by using `ephemeral_files` with the exact paths `/etc/hosts`
and `/etc/resolv.conf`. Use the following host configuration only on
memory restore. It also works on KVM with the matching runtime.

```yaml
restore:
  network_files:
    hosts: "127.0.1.1 epoch-1\n"
    resolv_conf: "nameserver 192.0.2.53\n"
```

An omitted field preserves the captured bytes and an empty string clears
the file. The guest checks the original content and the outer, executor
and primary process mount views before thaw. The original bind and its
permissions survive. A missing pin, changed file, inaccessible view or
old guest fails this attempt. Applications may still cache old answers
or maintain their own private mounts. No other file or init is replayed.

For a port initially held down, use `RuntimeSpec.OnSentryNetworkReady` and
`RestoreSpec.OnSentryNetworkReady`. Both callbacks run after Sentry configures
networking and before guest Init or restore hooks. Honor cancellation, bound
the operation, verify the current generation and await SetPortUp before
returning success. In the CLI, pass one end of a dedicated, connected Unix
stream socketpair as `--sentry-network-fd N` (N ≥ 3). Read `network_ready\n`
on the other end and reply `ok\n` within 30 seconds only after successful
activation. EOF, rejection or timeout fails the target. Omit the handshake
for an already usable binding. Keep management access gated independently.
Publish the endpoint only after `ready` on the separate `--ready-fd` stream.

On target failure, wait for target teardown. If the activation result was
lost, query and verify the attachment generation before detaching it. The
port owner releases the binding and can retry from the original checkpoint.
Make hooks idempotent as activation can precede a later startup failure.

## Compatibility and operational limits

- For a single writable root, supply a pre-populated compatible journal-free
  ext4 disk as `boot.root.base` without an overlay. A blank `mkfs://ext4`
  root lacks userspace. Keep the original root layout on memory restore.
- For an overlay root, use an external, flat, uncompressed EROFS lower.
  Supply a compatible journal-free ext4 upper or use
  `boot.root.overlay.diff_template: mkfs://ext4?size=64MiB`. The built-in
  generator produces a sparse, empty filesystem. Only when it actually
  creates a new overlay writer does Sentry initialize `upperdir` and
  `workdir`. A fresh writer stays private until attachment succeeds. Failed
  attachment releases the temporary writer so the same path can be retried.
  Existing writers, supplied templates and restored disks must
  already be usable. Direct EROFS-as-E remains unsupported.
- Up to eight named, static `boot.disks` can mix writable ext4 and EROFS
  plus ext4 overlays. Use `mounts` of type `disk` with the name in `source`
  and optional relative `subpath`. Multiple projections of a disk share a
  filesystem and an I/O budget. Sentry interprets and assembles filesystems
  with DirectFS disabled. The host exports private, fixed-size FUSE objects.
  All writable disks participate in the same checkpoint with memory.
  With a matching guest, `usage.enabled` reports the logical occupancy of
  each managed disk once, including overlays. Old guests may report
  unsupported. See [resource accounting](resources.md) for the separate
  `gvisor.cpu` and `gvisor.memory` series.
- Use `empty`, inherited image volumes and `tmpfs` for internal mounts.
  Mount options apply to tmpfs. Forward a host Unix socket to a guest service
  with `--connect /run/demo.sock:127.0.0.1:49983`. Reconnect clients after
  restore. Abstract `@kuasar-` targets are reserved.
- With a matching Runtime Bundle, `--connect` shares one dedicated forwarding
  relay per running sandbox. Each connection has an independent stream and
  target. A relay failure disconnects its streams. Reconnect to open a new
  session. Requests are never replayed. Snapshot capture drains and retires
  the relay before freezing. Rollback and restore establish fresh transports.
  Older bundles that exit before the initial greeting use one-shot forwarding.
  Upgrade guest-runtime first, then Sandboxer. Management, exec, KVM and TAP
  traffic keep their current paths. See [RFC #617](https://github.com/kuasar-sandbox/sandboxer/issues/617).
- `sandbox-init`, Init, plugins, exec and restore hooks use the existing runtime
  protocol. The tested `launch.systemd` modes are `off`, `runtime`, and `auto`
  selecting the bundled manager. Image-supplied managers require separate
  qualification. Keep `boot.cmdline` empty. Orchestrator Workspace
  and NFS remain outside this profile.
- Use the default or `resources.diff_cow.discard: auto`. After Sentry
  commits ext4 data block frees, the private byte bridge can discard complete
  pages on writable disks. Large runs share the write budget. Retained
  snapshots keep their data and physical reclamation depends on the backing
  store. The guest cannot request `manual` mode or issue FITRIM here.
- A private static cgroup supports fractional `allocatable.cpu`, `overhead`
  and `watermark_high` even with no explicit cgroup path. Omit `resources.startup.memory` or set it to capacity.
  Host pressure adjusts `memory.high` under a fixed capacity-plus-overhead
  `memory.max`. A lower target does not guarantee an immediate RSS reduction.
  Track `memory.current`, events and previous Holders separately. There is no
  virtio balloon or node controller.
- Managed owners can retain the current disk set and use offline `reset`
  with matching instance and run IDs. This produces a cold-boot artifact.
- Capture with local `checkpoint create --snapshot=true`. Disk and memfd share
  a commit decision. Restore consumes state and pages through private sources.
  Source continuation, disk-only capture, ordinary snapshot/export, Live and
  remote restore are unsupported. Keep a compatible restore environment even
  after switching new runs back to KVM.

## Binding a disk after launch

[Disk slots](https://github.com/kuasar-sandbox/sandboxer/issues/625) share the
eight data disk positions with static disks. Declare each slot and all its
targets before boot. The following fragment adds a variable-size slot.

```yaml
boot:
  disks:
    - name: work
      slot: {}
mounts:
  - {type: disk, source: work, subpath: input, target: /input}
  - {type: disk, source: work, subpath: output, target: /output}
```

Capture before binding to reuse the same empty template with different disks.
For example, create a 64 MiB disk for a running instance with path ID `demo`.

```bash
printf '%s\n' '{"kind":"disk","version":1,"size":67108864}' |
    sandbox-ctl disk bind --path-id demo --disk work --disk-spec -
sandbox-ctl disk list --path-id demo
```

Use `slot: {size: 64MiB}` for a fixed capacity. The first binding wins.
If confirmation is lost, retry the same source. Until confirmed, listing
and capture return a pending error. A different source cannot replace the
writer. There is no detach operation. A slot accepts a single writable
Sentry-compatible ext4 disk. Live delivery and layered slots are unsupported.

Access to an empty target returns an I/O error. A successful bind only
delivers the backing. The first access mounts ext4 inside the Sentry and
projects the requested directory, creating missing components. Invalid
media fail on access and stay bound. Usage sees the mounted disk once,
even with multiple projections. Local snapshots preserve empty, bound,
partially projected and fully mounted states. Keep the executor build and
runtime bundle paired with the snapshot.

Run `BIN=/opt/kuasar/bin bash test/gvisor/slots.sh` after the pairing check. The test uses a static BusyBox,
e2fsprogs and PyYAML. It checks reverse binding order around a static
disk, per-disk occupancy and four memory restores.

## Validate

Set `FIXTURE` and `PROBE` to absolute paths to prebuilt `test/fixtures/gvisorexec`
and `test/fixtures/gvisorexec/guest` executables to skip compilation as root.
From this checkout run the privileged [two-generation test](../test/gvisor/checkpoint.sh).
`BIN` must contain `sandbox-ctl`, `gvisor-bin/`, `vmlinux` and `sandbox-runtime.bundle`. Supply
a prepared lower containing static BusyBox and a compatible ext4 upper. The
script checks PID continuity, anonymous memory, shared dirty mappings, an
unlinked open file, disk writes, hook order, restore signals and mismatch refusal.

```bash
BIN=/opt/kuasar/bin SYSTEMD=runtime bash test/gvisor/checkpoint.sh lower.raw upper.raw
```

Set `GVISOR_TEST_DISKS=1` to test mkfs, eight mixed disks, concurrent writes,
subpaths, internal mounts, loopback forwarding and a private static cgroup.
Add `GVISOR_TEST_RETAIN=1` for managed retirement and idempotent Reset.

Set `GVISOR_TEST_NETWORK=1` with iproute2, nsenter and network namespace privileges to exercise a replacement TAP, wrong-MTU rejection, a restored TCP listener and a UDP-dependent hook on both restores.

Use `GVISOR_TEST_NETWORK=1` with `GVISOR_TEST_RECONFIGURE=wildcard|tcp|udp`
to test a move or a conflicting bind. For the managed file tests, choose
`GVISOR_TEST_NETWORK_FILES=preserve|refresh|modified|overmount|legacy`
with networking and the default disk set. Use the old guest only for
`legacy`. The refresh case can run together with `wildcard`. With
`GVISOR_TEST_EXT4_ROOT=1` supply a populated ext4 root as the second
argument. The eight-disk test compares each filesystem with in-guest StatFS.
