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
2. In [guest-runtime](https://github.com/kuasar-sandbox/guest-runtime/pull/170)
   build `make sandbox-init sandbox-runtime` from the revision with the Sentry
   entry point. Bind the resulting EROFS `sandbox-runtime.bundle` explicitly
   through `boot.runtime`. Use the same absolute path and content across restores.
3. In the [project fork](https://github.com/kuasar-sandbox/gvisor/tree/ad2f4c5204997a30d64027d90431bc44a6bf81c0/experimental/kuasar)
   check out `ad2f4c5204997a30d64027d90431bc44a6bf81c0` and run
   `bash experimental/kuasar/build.sh executor`. The script checks its generated
   Go source input. Deploy the contents of `out` under the printed
   build directory together. Keep `runsc`, its adjacent `gvisor-bin/` helpers
   and `sums` in the same layout.

```bash
export SANDBOX_GVISOR_PATH=/opt/kuasar/gvisor/runsc
(cd /opt/kuasar/gvisor && sha256sum -c sums)
"$SANDBOX_GVISOR_PATH" --version
```

Expect `runsc version kuasar-v1-<build hash>`. Use trusted local checkpoints
and keep their matching build until retirement. Reject incompatible state.
Changing the executor field cannot convert a snapshot.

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

## Compatibility and operational limits

- Use one overlay root, flat uncompressed EROFS and a preformatted supported
  journal-free ext4 upper. Wrap the disk sources in Kuasar artifacts. Direct
  EROFS-as-E and host `mkfs://` templates are rejected. The host serves opaque
  bytes through private fixed-size FUSE objects. Sentry interprets and assembles
  the application filesystem with DirectFS disabled. Read-only mapped data can
  be reclaimed. Upper writes go through DiffStore. Disk I/O budgets apply to
  requests reaching the block bridge.
- `sandbox-init`, Init, plugins, exec and restore hooks use the existing runtime
  protocol. The tested `launch.systemd` modes are `off`, `runtime`, and `auto`
  selecting the bundled manager. Image-supplied managers require separate
  qualification. Keep `boot.cmdline` empty. External networking, mounts, extra
  disks, Workspace, forwarding and discard are outside this profile.
- Use static resources. Omit `resources.startup.memory` or set it to capacity.
  Host pressure adjusts `memory.high` under a fixed capacity-plus-overhead
  `memory.max`. A lower target does not guarantee an immediate RSS reduction.
  Track `memory.current`, events and previous Holders separately. There is no
  virtio balloon or node controller.
- Capture with local `checkpoint create --snapshot=true`. Disk and memfd share
  a commit decision. Restore consumes state and pages through private sources.
  Source continuation, disk-only capture, ordinary snapshot/export, Live and
  remote restore are unsupported. Keep a compatible restore environment even
  after switching new runs back to KVM.

## Validate

From this checkout run the privileged [two-generation test](../test/gvisor/checkpoint.sh).
`BIN` must contain `sandbox-ctl`, `vmlinux` and `sandbox-runtime.bundle`. Supply
a prepared lower containing static BusyBox and a compatible ext4 upper. The
script checks PID continuity, anonymous memory, shared dirty mappings, an
unlinked open file, disk writes, hook order, restore signals and mismatch refusal.

```bash
BIN=/opt/kuasar/bin SYSTEMD=runtime bash test/gvisor/checkpoint.sh lower.raw upper.raw
```
