[English](checkpoint-holder.md) | [简体中文](checkpoint-holder_zh.md)

# Whole-machine checkpoint holders

A terminal whole-machine checkpoint, with or without memory, commits one immutable
capture group. Pause succeeds after an independent Holder can serve every member
and the original runtime has logically retired. Managed Pause also commits the
exact operation, source and retirement ownership. Disk replay, named-version
registration and memory saving may still be running.

This applies to named whole-machine checkpoints. Ordinary snapshot/export and
Builder output keep their existing behavior. Disk-only captures with --resume
and single-disk captures remain synchronous. They wait for disk ownership before
freezing. Named memory captures do not support --resume.

New managed checkpoint Holders take no format argument. E and S descriptors
use local tarstream under the configured local encryption policy. The disk
and native memory versions use DIFF. Only explicit [Live reception](artifacts.md)
accepts `holder --mode local|bundle`. During upgrades, the Holder still accepts
`--checkpoint-mode` from an older process, including the legacy memory handoff.

## Availability and ownership

The version 3 checkpoint E identifies a group and its frozen Generation. The
group binds checkpointID, E, optional S, every disk, producer identity and managed
operation. Each disk records DiffID, BaseID, capacity, encryption, inherited inode
identities and its exact next checkpoint epoch. Member completion records contain
the verified physical version. Live identity uses the frozen group generation and
member identity, so local completion does not change the reference.

The Holder serves disk Upper only. Sealed dirty packs override its exclusively
owned DIFF; Hole is resolved against Base by the consumer. Clean disks need no
dirty memfd, but still participate in version registration. All members are
prepared before the irreversible commit. A precommit failure aborts the complete
group. After commit the old runtime never resumes; uncertain acknowledgements
reconcile the same operation while its inherited inputs remain protected. The
committed identity remains visible if member creation is interrupted. Normal
opens can repair missing disk completion after the writer exits, but only from
the exact named version and generation.

At startup the Holder combines the committed presence bitmap with the sealed
Data and Zero entries. Both kinds mask the parent. Local readers open with this
bitmap and query the index for exact runs on demand. An unread index error may
therefore surface at first access or export. The Holder verifies coverage after
replay and against the pinned named version before switching readers. Older
local peers can still exchange the full run list. The registration deadline
and the cross-host Live protocol are unchanged.

A same-sandbox successor protects the group and claims an exact RunID and token.
Before takeover, selection and filesystem preflight use the frozen view. Reads
and partial writes resolve private cache, frozen Upper, then Base. Writes and
DISCARD remain in private cache; workers, maintenance and direct discard bypasses
cannot mutate the active DIFF. Full cache waits and frozen Upper reads preserve
request and runtime cancellation. Fully local reopen still checks the exclusive
successor claim under directory ownership.

Once every disk is local, the Holder drains its active readers and releases
writers and the directory without waiting for memory. The successor acquires the
complete set, rechecks identities, head, epochs and its claim, invalidates Current
for changed disks, retains its private cache and enables workers. Failed successor
evidence fences offline reset/export. Another Pause waits for this transfer
outside capture, source and lifecycle locks; earlier memory holders do not gate it.
Worker transitions finish before readiness is published. Disk save failures wake
dependent callers with the member and stage; safely rolled-back space reservations
can retry from frozen inputs, while uncertain writer failures fail takeover.

## Memory history and collection

Checkpoint mode limits final resources.capacity.memory to 32 GiB, inclusive,
including disk-only use. Restore also checks CH/config/payload capacity agreement.
Allocatable memory and resident bytes are not the capacity limit. Ordinary
snapshot limits and compatible old artifact reads remain unchanged.

New memory checkpoints always merge eligible local history. merge_ref missing,
true and false are accepted; false is ignored before conflict checks, reference
budgeting and working-set selection. Ordinary snapshot policy and legacy working
sets keep their previous semantics.

A linear local history shares a versioned memory DIFF under memory/diffs/.
Changed materialized pages write Data, released unmaterialized pages write Zero,
and other pages inherit. Saving waits for its predecessor in the background.
Exact predecessor, capacity, ordered external baseline, encryption and current
head must match for reuse; branches and incompatible roots get a separate DIFF.

New readers of a completed memory member open its cumulative named version,
including inherited Data and Zero. Readers opened against an incremental layout
keep their original projection and parent protection. Collection deletes exact
unreferenced version names, never another member's shared DIFF.

A pending group protects its entire direct predecessor until both disks and
memory are local. Logical user checkpoint removal and retention quota remain
separate from this temporary protection. Readers and failed retryable saves keep
their required versions and inputs. Missing sources fail explicitly. Paused cleanup
retains retry responsibility until the group is local. Running maintenance resumes
authorized physical deletion after a verified saver exits and continues bounded
GC after readers release their pins, without another user operation.

## Deployment and durability

Pause success is an availability and retirement boundary. Unreplayed disk pages
and unsaved memory may exist only in volatile memfds; loss of the last volatile
source can invalidate the checkpoint and dependent runtime. Guest FLUSH retains
its existing persistence semantics.

Deploy reader, takeover, retirement and collection support together. Before
upgrading, drain or export checkpoint-enabled instances larger than 32 GiB with
the old version. Before rollback, finish active Holders and export or remove new
local groups and versioned memory that the old reader cannot understand.

Dirty packs temporarily coexist with runtime caches and possibly successor
caches. Disk-only holders do not transfer or retain Guest RAM quota. This change
adds no disk-pack quota protocol or OOM guarantee.

See [issue #553](https://github.com/kuasar-sandbox/sandboxer/issues/553) for the
acceptance matrix and [artifact formats](artifacts.md) for portable output.
