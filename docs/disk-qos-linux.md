[English](disk-qos-linux.md) | [简体中文](disk-qos-linux_zh.md)

# Linux host I/O controls

`resources.diff_cow` controls sandboxer's rate and dirty-memory budgets. The
controls below operate at different boundaries: diffstore's thread I/O priority
and the host block I/O attributed to a runner or builder service. They do not
provide a minimum throughput or a latency guarantee.

<a id="io-control-boundaries"></a>

## Choose the control boundary

| Goal | Control | What it measures |
| --- | --- | --- |
| Bound Guest disk request rate | [`resources.diff_cow` bandwidth/IOPS fields](configuration.md#diff-cow-policy) | Logical read/write requests admitted by sandboxer; aggregate and per-disk limits both apply. |
| Bound pending dirty data | `max_dirty_size` and `max_dirty_size_per_disk` in the same policy | Dirty cache reservations, including in-flight writeback; this is a memory bound. |
| Prefer diffstore's physical reads/writes during contention | [DIO priority](#dio-priority) | Temporary thread I/O priority, subject to the active block scheduler. |
| Bound Host block traffic from a complete runner/build | [Parent-service I/O limits](#service-policy) | Host block I/O charged to the service and its descendants on the selected device. |

Guest request limits do not cap every Host artifact write. For example, snapshot
output and publication can produce additional Host I/O. Apply a parent-service
limit when the goal is to protect the backing device from all attributed work,
and verify the process and device membership below. Neither logical IOPS nor
Host IOPS can be inferred from the other because caching, merging and writeback
change the request stream.

<a id="dio-priority"></a>

## Diffstore DIO priority

The common diffstore positional read/write helper attempts best-effort class,
level zero (`BE0`) for the actual synchronous I/O, including its existing EINTR
retry loop. No additional configuration is required. It preserves an existing
RT or BE0 priority, including the effective RT class of an unset I/O priority
on a FIFO, RR, or DEADLINE CPU thread.

Temporary priority changes run on a goroutine whose entire lifetime belongs to
the helper. After I/O, the helper restores the execution thread's exact original
priority. If restoration fails, that goroutine retains its thread lock and
returns, causing Go to retire the thread from scheduling. Ordinary OS threads
terminate; Go's initial OS thread remains permanently parked. Neither is reused
for other goroutines. An arbitrary caller, including an export command or an
already pinned vhost worker, need not exit to prevent thread-pool contamination.

Priority query, setup, and restoration failures produce a bounded warning once
per failure stage. They do not replace the actual I/O byte count or error,
invalidate a successful write, cause a retry, or introduce a new cache fatal
condition. Real I/O failures retain their existing handling. A partial transfer
is never replayed just because priority management failed.

### Deployment conditions and cost

* I/O priority is scheduler-dependent. BFQ distinguishes BE levels. A typical
  unset priority on a normal `nice=0` thread corresponds to BE4.
* Linux mq-deadline implementations that schedule by class, including the
  examined Linux 6.18 implementation, place NONE and BE in the same class queue;
  setting BE0 instead of BE4 does not give a separate BE-level scheduling share.
* The helper does not change, discover, or qualify the host's scheduler.
  Successful `ioprio_set` is not evidence of a physical-device benefit. The
  helper's execution cost remains even on a device that does not distinguish
  BE levels. Cgroup priority policies and ancestors can also affect the result.
* O_DIRECT setup is not proof of physical cache bypass. When an existing
  diffstore path falls back to buffered writes, later filesystem writeback does
  not generally inherit the dirtying thread's temporary I/O priority.
* Moving an operation from a pinned vhost thread to the helper has a measurable
  handoff cost. Cache hits do not enter this syscall helper, but frequent small
  DIOs can be sensitive to that cost. Qualify the actual device and workload
  before assuming an end-to-end improvement; use the [repeatable measurement](#measure-overhead) below.

For a deployment that relies on BE-level differentiation, select and qualify a
scheduler that implements it, such as BFQ, during Host provisioning. Verify kernel
support and compare the actual mixed workload before rollout. An active scheduler
that ignores BE levels cannot deliver this priority distinction merely because
`ioprio_set` succeeds.

The priority scope is limited to diffstore's common DIO read/write path. It does
not permanently raise a complete vhost worker, pin one additional permanent
thread per disk, or add a global I/O queue.

<a id="backing-device"></a>

## Find the host backing device

Run these read-only checks on the native host, using an existing diff file:

```sh
DIFF_PATH=/absolute/path/to/an/existing/diff-file
findmnt -T "$DIFF_PATH" -o TARGET,SOURCE,FSTYPE,MAJ:MIN
lsblk -o NAME,TYPE,PKNAME,MAJ:MIN,FSTYPE,MOUNTPOINTS
stat -fc %T /sys/fs/cgroup
cat /sys/fs/cgroup/cgroup.controllers
```

The cgroup filesystem should report `cgroup2fs`, and the relevant hierarchy must
provide the `io` controller. Identify the device that actually provides the
backing storage. The following example assumes that it has been verified as `/dev/nvme0n1`; replace it for the
host being configured:

```sh
QOS_DEVICE=/dev/nvme0n1
QOS_KNAME=$(lsblk -dn -o KNAME "$QOS_DEVICE")
lsblk -dn -o NAME,TYPE,MAJ:MIN "$QOS_DEVICE"
cat "/sys/class/block/$QOS_KNAME/queue/scheduler"
```

`[bfq]` identifies the active scheduler. This procedure does not switch a shared
device's scheduler. Verify the complete device mapping for dm, RAID, and other
stacked storage; a guest device name or an unchecked filesystem-device lookup
is not sufficient.

<a id="service-policy"></a>

## Configure runner and builder parent services

The orchestrator's `resource_listen.pools[].unit_dropins` accepts absolute paths
to systemd fragments. The same resource-pool fragment is copied to the runner
and builder templates that select that resource pool.

Example `/etc/kuasar/pools/io.conf`, assuming the device above:

```ini
[Service]
IOAccounting=yes
IOReadBandwidthMax=/dev/nvme0n1 50M
IOWriteBandwidthMax=/dev/nvme0n1 20M
IOReadIOPSMax=/dev/nvme0n1 1000
IOWriteIOPSMax=/dev/nvme0n1 500
```

These are illustrative limits for each service instance, not defaults. systemd
uses decimal multipliers for `M` here. The limits account for host block I/O,
whose requests and byte counts differ from sandboxer's logical disk I/O.

An optional `IOWeight=200` configures a relative weight among siblings at that
cgroup level. It is not a bandwidth reservation. BFQ group scheduling requires
kernel support and an active BFQ scheduler. systemd versions with BFQ support
also apply `IOWeight` through `io.bfq.weight`; read back the effective values.
Weights on services in different slices do not by themselves define the
relative allocation of those slices.

Minimal related orchestrator configuration:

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

For an existing deployment, add the fragment to its existing target pool and
retain its capacity, allocatable budgets, and other pool entries. Do not replace
the full lists with this minimal example. `size: 0` disables idle prewarming; it
does not set execution capacity to zero.

At conductor startup, `InstallUnits` installs the templates and fragments and
reloads systemd when files change. For this example, the generated fragments are:

```text
/etc/systemd/system/runner-io@.service.d/50-kuasar-resource-pool-0000.conf
/etc/systemd/system/builder-io@.service.d/50-kuasar-resource-pool-0000.conf
```

Use the deployment's existing conductor configuration rollout procedure.
`units.install: false` leaves installation to the operator and does not read or
install these source fragments.

**Each service instance receives its own limit.** A pool with several instances
does not automatically share a single 50 MB/s allowance. An aggregate slice
limit is a separate cgroup-level deployment decision.

The generated parent service contains sibling `ctl` and `vmm` cgroups.
`node-ctl` and its `sandbox-ctl` child reside in `ctl`; the VMM is started in
`vmm`. The parent service is the common boundary for both. Limiting only `vmm`
omits diffstore I/O performed by `sandbox-ctl`.

<a id="verify-enforcement"></a>

## Verify a running instance

```sh
systemctl cat runner-io@.service builder-io@.service
systemctl list-units --all --no-pager \
  'runner-io@*.service' 'builder-io@*.service'
```

Select an actual existing instance, then inspect its properties and cgroup:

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

When using BFQ weights, also inspect
`/sys/fs/cgroup$QOS_CGROUP/io.bfq.weight`. Confirm the major:minor device in
`io.max`, process membership, and accounting deltas under an isolated test.
Do not infer successful enforcement from the fragment alone. `io.max` permits
temporary bursts; it is not an exact per-request completion schedule.

Buffered writeback requires filesystem cgroup-writeback support and follows
inode ownership. The kernel documents support for ext2, ext4, btrfs, f2fs, and
xfs; simultaneous writes to one inode from multiple cgroups are not accurately
attributed in all cases. Parent process membership alone does not establish
ownership of every associated filesystem writeback.

<a id="measure-overhead"></a>

## Measure priority overhead and enforcement

Priority promotion can add thread handoff and syscall overhead. Measure it on
the selected Host and storage rather than assuming that BE0 improves throughput.
The opt-in [direct-read benchmark](../pkg/diffstore/internal/directio/priority_bench_linux_test.go)
requires an isolated existing file containing at least 4 KiB on a filesystem
that supports O_DIRECT:

```sh
SANDBOXER_DIO_BENCH_FILE=/absolute/path/to/an/isolated/data-file \
  go test ./pkg/diffstore/internal/directio -run '^$' \
  -bench '^BenchmarkIOPriorityDirectRead$' -benchtime=1000x -count=3
```

The benchmark performs reads only. It does not create the test file, switch a
scheduler, or drop Host caches. Its cases distinguish the relevant costs:

| Case | Purpose |
| --- | --- |
| `plain_pinned` | Direct read with a pinned caller and no priority helper. |
| `priority_pinned` | Priority helper with a pinned caller, including any handoff. |
| `priority_unpinned` | The helper from an ordinary goroutine. |
| `already_BE0_pinned` | An already-BE0 caller, which can avoid the promotion handoff. |

Record the kernel, Go version, storage and filesystem, active scheduler, source
revision, request size, competing workload and cache conditions with the results.
Compare idle and contended reads separately. A loop-device or cached-file result
describes that setup; use the real target device and application workload to
assess deployment throughput and latency.

For parent-service limits, compare `io.stat` deltas over a known interval with
the effective `io.max` values, checking both `ctl` and `vmm` membership. Use the
same parent when testing their combined limit. An `IOWeight` test also needs a
competing sibling at the relevant cgroup level and a scheduler that implements
weights. Short bursts and Guest-visible IOPS alone do not establish Host
bandwidth enforcement. Keep deployment measurements with their environment and
workload inputs.

The [priority implementation](../pkg/diffstore/internal/directio/priority_linux.go)
and its [regressions](../pkg/diffstore/internal/directio/priority_linux_test.go)
define priority preservation, bounded diagnostics, and thread retirement after a
failed restore. These correctness checks are separate from device-performance
measurement.

## References

* [Go runtime thread retirement (`mexit`)](https://go.dev/src/runtime/proc.go)
* [Linux I/O priorities](https://docs.kernel.org/block/ioprio.html)
* [BFQ scheduling and group support](https://docs.kernel.org/block/bfq-iosched.html)
* [Linux mq-deadline implementation, v6.18](https://github.com/torvalds/linux/blob/v6.18/block/mq-deadline.c)
* [Cgroup v2 IO and writeback](https://docs.kernel.org/admin-guide/cgroup-v2.html)
* [systemd resource controls](https://www.freedesktop.org/software/systemd/man/latest/systemd.resource-control.html)
* [Orchestrator resource-pool fields](https://github.com/kuasar-sandbox/orchestrator/blob/main/config/resource_pools.go)
* [Orchestrator unit installation](https://github.com/kuasar-sandbox/orchestrator/blob/main/internal/orch/units.go)

[Resource control and usage](resources.md) · [Diff-COW configuration](configuration.md#diff-cow-policy) · [Block storage](block-storage.md)
