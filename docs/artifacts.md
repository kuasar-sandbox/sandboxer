[English](artifacts.md) | [简体中文](artifacts_zh.md)

# Sandbox and Snapshot artifacts

This page owns runnable Sandbox E and memory Snapshot S as immutable state
objects: their schemas, source identity, dependency graph, offline construction,
publication and retained-state cleanup. Start with the role/carrier model before
choosing assembly, offline reset or publication. Every operation below identifies
its root commit and the state it may retain on failure.

Use [Runtime](runtime.md#capture-barrier) for capturing a running VM and coordinating
freeze/resume; use [block storage](block-storage.md#checkpoints) for per-disk
checkpoint persistence and administration. The [memory subsystem](memory.md)
owns capture and restore of memory pages. Accelerator owns generic tarstream,
Manifest and Bundle bytes; this page owns their E/S interpretation.

## Choose a task

| Task | Start here | Result to keep |
| --- | --- | --- |
| Understand E, S and a single disk | [Artifact model](#artifact-model), [carriers](#carriers) | An E/S root reference or a complete DiskV1 description |
| Build a cold-start artifact from an image | [Image-to-E assembly](#assemble) | `sandboxRef` |
| Capture a running sandbox | [Runtime capture](runtime.md#capture-barrier); [managed checkpoints](block-storage.md#checkpoints) | The capture JSON and its output/checkpoint directory |
| Recover retained disks after a run ends | [Ended export](runtime.md#export); [offline Reset](#offline-reset) | Exported E, or the exact reset operation ID and returned E |
| Publish E/S or one disk for another host | [Publish](#publish), [result formats](#publication-report) | The final root reference or `disk`, plus required storage/location bindings |
| Consume frozen state while it is copied | [Live Publish](#live-publish) | Ready report, service route and receiver completion state |
| Inspect a root or reduce its parent chain | [Info](#inspect), [reference rewriting](#reference-rewriting) | Parsed configuration or the newly published root |
| Delete retained state safely | [Checkpoint cleanup](#checkpoint-history), [disk reclamation](block-storage.md#discard-and-reclamation) | A complete keep set; publication results alone do not authorize deletion |

`DiskV1` describes one complete data disk: an ordered immutable layer graph and
its logical capacity. It has no VM memory or workload configuration. Its exact
fields and binding workflow are in [disk configuration](configuration.md#late-binding).

<a id="artifact-model"></a>

## Artifact model

The system distinguishes four logical roles:

| Role | Suffix | Logical content | Purpose |
|---|---|---|---|
| Container image | `.image` when materialized | `EROFS + ZIP(config.json)` | Read-only container rootfs and OCI image defaults |
| Disk overlay | `.overlay` | Sparse block payload | Writable layer of a root or data disk |
| Sandbox E | `.sandbox` | Root payload + strict ZIP | Complete portable workload for repeatable cold starts |
| Snapshot S | `.snapshot` | Memory payload + strict ZIP | Resume running processes and VMM/guest memory state |

`E` means a runnable Sandbox artifact; `S` means a memory Snapshot. Their responsibilities are not interchangeable:

| Input / operation | Result | Execution semantics |
| --- | --- | --- |
| Explicit `sandbox.yaml` + `run --config` | Live Runtime | Cold start |
| Sandbox E + `run --from` | Live Runtime | Cold start from portable defaults |
| Snapshot S + `run --restore` | Live Runtime | Resume memory and execution state; S references its E through `sandbox_ref` |
| Running `export` | E | Cold-start workload and disk state |
| Image-to-E assembly | E | No VM is started |
| Memory snapshot | E + S | S is the operation root |

The following models do not exist:

- There is no `snapshot --memory=false`.
- There is no zero-size memory Snapshot.
- `run --restore` has no cold-boot branch.
- `snapshot.cfg` does not store the disk graph, launch, mounts, files, or init.
- Cold boot is not wrapped as restore.

<a id="carriers"></a>

### Logical roles and physical carriers

Logical content and physical carrier are independent. The same `.image`, `.overlay`, `.sandbox`, or `.snapshot` logical source can use these carriers:

| Carrier | Reference | Notes |
|---|---|---|
| Local tarstream | `file://<basename>@digest:<digest>` or `@hmac:<digest>` | The tarstream envelope authoritatively declares the sparse map |
| Manifest | `manifest://<key>` | Manifest configuration controls chunk/Manifest encryption and verification |
| Manifest Bundle | `file://<bundle>@manifest:<key>` | One ZIP64 Bundle can carry the root and its complete dependent Manifest graph |

In local mode, materialized content-addressed filenames are `<digest>.<role>`. Immutable root carriers use `.image`; `.overlay` denotes a separately materialized writable disk layer. The current writable root top is already the Sandbox E payload and is not duplicated as an `.overlay`. Provisioned container-image inputs may still use an explicit basename such as `.erofs`. `<sid>.sandbox` and `<sid>.snapshot` are semantic symlinks updated after a successful commit. In Bundle mode, the semantic symlink points to the `<key>.bundle` carrying the root Manifest. An alias SID must be one safe path component. Commit uses a temporary symlink and atomic rename, and refuses to replace an existing regular file or directory. These are node-local output semantics; named ref-locations use the separate shared-location commit protocol in [Local and named-location tarstream encryption](#artifact-publication) and create no aliases.

The block backend, restore code, and publisher first open the carrier, then parse the content according to its logical role. Outer ZIP magic identifies a Bundle carrier, not its logical role.

Generic carrier bytes are defined by [Accelerator file artifacts](https://github.com/kuasar-sandbox/accelerator/blob/main/docs/artifacts.md). The host lifecycle here owns the E/S logical schemas and publication rules; [Guest ABI](guest-abi.md) owns host/Guest coordination.

### Snapshot runtime declarations

Readers accept an optional terminal
`@runtime:<basename>:digest:<64-lowercase-hex>` on a Snapshot S reference, using
the shared Accelerator parser. Legacy references without a declaration remain
valid; a present malformed declaration fails. Bundle and tarstream are carrier
choices and obey the same declaration rules.

Publishing or relocating that same S preserves its declaration in `snapshotRef`.
Selecting its E or a disk member does not inherit it. The declaration is outside
the content graph: `snapshot.cfg` parent references and physical Bundle dependency
refs use the base reference. Re-snapshotting an annotated input therefore does not
change parent keys, introduce extra layers, or add another data-reading path.
Actual runtime compatibility is still checked from the captured portable config
at restore time.

A new memory capture takes the basename and content digest from its own
immutable `PortableConfig.Boot.Runtime`. Runtime filenames do not require a
`.bundle` suffix: names such as `sandbox-runtime.erofs`,
`sandbox-runtime.bundle-26.11.0.B002`, and `runtime` remain valid. The optional
annotation has its own bounded UTF-8 basename grammar. If an otherwise valid
historical C0 name cannot be represented there (for example, it contains a
control character or a literal `@runtime` marker), capture retains the original
identity in E and produces an unannotated S reference. This metadata limitation
does not block memory capture or weaken runtime-format and digest checks.
Malformed incoming snapshot declarations are still errors.

When representable, the declaration is attached before the parent commits the
capture projection in the content record, so a lost reply or later background save cannot replace
it with the host's current default. Re-exporting an existing unannotated source
does not invent a declaration. There is no new runtime column,
data-reading path, or declaration-versus-payload validator. Deliver the updated
Accelerator, Sandboxer and Orchestrator readers before deploying this producer;
old readers are not supported consumers of annotated output.

<a id="platform-boundary"></a>

## Responsibility boundaries

`sandboxer` provides the complete E/S capabilities but does not define orchestrator's durable API. The recommended upper-layer mapping is:

```text
memory=true  -> kind=snapshot, ref=<Snapshot S>
memory=false -> kind=sandbox,  ref=<Sandbox E>
```

The ordinary data plane must not treat Sandbox E as memory state that can wake automatically. Starting from E requires explicit cold `Connect` semantics.

<a id="assemble"></a>

## Image-to-Sandbox-E assembly

Use `publish --from` to assemble E directly from a frozen image without a VM:

```bash
sandbox-ctl publish --from ./flattened.img --config sandbox.yaml --output /artifacts --json
# Or --to-ref-location archive=file:///srv/artifacts; no directory target selects Store.
```

Assembly requires explicit configuration and uses the shared directory publisher or Store without a complete intermediate .sandbox. Output has no semantic aliases; running-instance selectors, resume, checkpoint creation and memory options are invalid.

Input must be a flattened `EROFS + ZIP(config.json)`, not an already wrapped `.sandbox`:

```text
open carrier -> validate flattened image -> retain config.json bytes
load explicit config -> apply image defaults -> build direct-EROFS C1
rebuild EROFS + ZIP(config.json,sandbox.runtime.cfg)
emit local/Manifest/Bundle E -> commit E root
```

This creates no VM and needs no freeze, but still validates portable identities, limits, carrier admission, and output atomicity. The CLI is a thin wrapper around package APIs:

```text
OpenFlattenedImage
  -> PrepareSandboxEConfig
  -> AssembleSandboxE (logical sparse.Source)
  -> caller-selected direct publisher
```

`AssembleSandboxE` does not create a complete intermediate `.sandbox`. It borrows the caller-owned `FlattenedImage`, preserves the payload's Hole/Zero/Data map and byte-for-byte `config.json`, and appends canonical `sandbox.runtime.cfg`. Context cancellation can interrupt opening, configuration-ref canonicalization, image validation, and later sink consumption. Malformed image, JSON, or portable configuration fails closed before a root ref is published. Embedded multitask processes must not switch tenants by changing global `MANIFEST_KEY`; they should pass a task-scoped resolver through `NewProcessStorageWithCustomerKey`. `ProcessStorage` evaluates it at most once and fixes the same customer key for its fetch, ingest, and local-codec operations.

<a id="offline-reset"></a>

### Retained current disks and offline Reset

A managed parent opts into current-disk retention with `RuntimeSpec.CurrentRun`
(or `RunOptions.CurrentRun` / `restore.Options.CurrentRun`): its `SandboxID`, unique
parent `InstanceID`, and exact `RunID`. A matching SandboxID is required; retention is independent of the checkpoint backend. The CLI exposes the same contract:

```bash
sandbox-ctl run --config sandbox.yaml --sandbox-id demo --enable-checkpoint \
  --retain-instance INSTANCE_ID --run-id RUN_ID --base-root /var/lib/sandbox
# After fencing and releasing that exact runner:
sandbox-ctl reset --checkpoint-dir /var/lib/sandbox/demo/checkpoint \
  --sandbox-id demo --instance-id INSTANCE_ID --run-id RUN_ID \
  --operation-id RESET_OPERATION_ID --json
```

The shared cold/image/E and memory-restore paths record canonical portable C0,
the complete root/named-disk graph, DIFF identities and capacities, parent/run
binding, directory identity, and necessary immutable dependencies before exposing
writable disks to the guest. The description lives in the parent's checkpoint
directory, outside RunDir, and is replaced for every run, including reuse of the
same DIFFs. Local materialized lowers and Bundle carriers retain their immutable
identities; same-filesystem collection uses hard links. Close and failure cleanup
may release their temporary paths. Callers without `CurrentRun` retain the
previous temporary-data semantics.

Ordinary backends use a new local description version binding actual initialized files, physical identity, capacity and parents without invented DiffID/BaseID values. Cold start, restore and BindDisk update that binding; nil CurrentRun keeps temporary semantics. After exit, use `export --state-dir DIR --run-id ID --output OUT`. It acquires the existing owner lock, rereads the exact run and exports read-only without Reset or version creation. Reset below still requires a versioned backend.

`artifact.ProcessStorage.ResetCurrentDisks` is the single offline implementation;
the CLI is a thin adapter. It acquires directory ownership, checks the exact
parent/run and entire disk/dependency set, and opens existing initialized DIFFs.
It never creates missing disks, waits for an exited initializer, or substitutes
a template, an older run, or a user checkpoint. One durable operation ID fixes a
version on every disk and creates standard E without memory state. It does not
start a VM or consume a user checkpoint; historical versions remain unchanged.
The caller commits the returned `sandbox_ref` as its E-only source after success;
the SDK has no parent lifecycle database.

CLI exit code 75 means an interrupted operation or lost result delivery. Reopen
the same durable operation ID; do not record a definitive failure. This includes
handled SIGTERM/SIGINT. Ordinary validation failures return 1; usage errors return 2.

The caller must persist the operation ID and prevent all lifecycle/source writers
from admission through final commit or explicit failure, including across process
restart. The directory lock covers each SDK call; it does not replace that durable
lifecycle fence between retries. `CurrentCheckpoint` is not a general write
generation counter. Repeating the same operation checks its bound description
and partial versions before continuing; an existing file or version alone is not
success. Operation records, partial versions, E outputs and dependencies remain
parent-owned and are reclaimed by full parent deletion. Selective checkpoint
cleanup retains current dependencies and active DIFFs while still validating
requested historical versions. The existing guest FLUSH/capture contract applies;
this adds no host power-loss durability guarantee.

Online version collectors must also retain the original ResumeSource after a
successful launch. `ProcessStorage.CheckpointVersions` returns the exact local
`DiffID`/version pairs for that source and its `Retain` captures, using the same
complete metadata plan as cleanup. Call it under the source mutation fence and
exclude every returned pair from deletion; a failed plan returns no partial set.

<a id="inspect"></a>

## `sandbox-ctl info`

```text
sandbox-ctl info [--json] [--manifest-config manifest.yaml] <artifact>
```

- For E, output is `sandbox.runtime.cfg`.
- For S, default output is the original minimal `snapshot.cfg`, containing at least `sandbox_ref`.
- For S, `--json` preserves the resolved view needed by existing machine callers: `Version`, `SandboxRef`, and memory `FromRefs` come from S; `Resources`, `Boot`, `Launch`, and `Metadata` derive only from the E referenced by S. This view is not written back to S and is not a second snapshot provenance schema.
- Malformed, ambiguous, or logical roots that are neither E nor S fail closed.

Local crypto, Manifest, Bundle, selectors, and named ref-locations use the same opener as run/publish.

<a id="publish"></a>

## `sandbox-ctl publish`

```bash
# Publish to Manifest store.
sandbox-ctl publish --manifest-config manifest.yaml ./s1.snapshot

# Publish to a trusted named file location.
sandbox-ctl publish \
  --manifest-config manifest.yaml \
  --to-ref-location release=file:///srv/sandbox-artifacts \
  --ref-location source=file:///srv/source \
  ./s1.sandbox
```

Anonymous directories use `publish --output DIR` and keep basenames in public references and reports. They share the named-location protocol: O_EXCL creation at the final content path, Close followed by reopened validation, and bounded verification of an existing concurrent target. Failure removes only a file independently confirmed to be incomplete and still owned by that call. Complete files and files whose completeness cannot be established are retained. No target link/rename/semantic aliases or complete payload/memory-carrier staging is used. Committed dependencies may remain after later failure; this is not an fsync-level graph transaction. Generated directory sources may need an identity pass; Store publication adds no tarstream identity prepass.

`publish --mode local|bundle` (default `local`) selects the file carrier only for payloads generated by this operation: tarstream for `local`, Manifest Bundle for `bundle`. Copying, moving, or changing only metadata/references inherits each source's actual carrier. Extracting an existing disk payload from E also inherits its carrier: removing the E envelope or changing the artifact role does not generate new payload. E and S are independent, so all four combinations are supported. Named terminal whole-machine captures hand the disk set and optional memory to a [Checkpoint Holder](checkpoint-holder.md). Single-disk and disk-only resume captures still pin versions synchronously. Capture rejects mode. New E/S descriptors use local storage and new memory histories use a shared versioned DIFF. Publication selects carriers for newly materialized payloads and preserves existing file carriers. Manifest Store always receives native Manifests/Chunks without extra tarstream or Bundle staging. SDK callers use `Publisher.WithMode` and `PublishDiskRequest.Mode`.

A memory checkpoint's small descriptor and page map do not select the output format. The publication mode applies to versioned DIFFs, frozen memory still served by a Holder, filtered history and newly combined payloads. A directly reused complete memory file keeps its own carrier even when the descriptor uses a different format. The working set and its history are planned separately. A local memory lower still occupies one reference position and preserves its dirty union. Automatic reduction creates a new payload. An explicit reduction target inherits a carrier only when it supplies a complete reusable payload.

<a id="reference-rewriting"></a>

### Reference rewriting and whole-chain reduction

`publish` accepts local paths, located tarstream refs, Bundle selectors and
`manifest://` roots. The logical root is Sandbox E or Snapshot S. `PublishSource`
also accepts an already assembled Snapshot while retaining caller ownership.

```text
sandbox-ctl publish [existing storage/location options]
  [--replace-ref OLD=NEW ...]
  [--reduce-ref A=X | A | any ...]
  [--skip-verify-ref=false|true] [--json] [--quiet]
  SOURCE
```

`upload-snapshot` uses the same implementation. One-to-one replacement keeps
ordered layer positions. For Snapshot input, the current E's internal disk
references are included: E is republished and the resulting ref is installed in
`sandbox_ref` before the new S is published. Rules match original positions once.

Each replacement rule exclusively owns both its OLD and NEW references. Rule
pairs must have disjoint endpoints: repeated rules, shared sources or targets,
chained replacements and cycles are overlap errors. A replacement and a
reduction must also be disjoint across the reduction's original top, every
lower and its explicit target. This includes automatically merged chains.
`--reduce-ref=any` is used without replacement rules. Independent operations
on disjoint references/devices may share one invocation.

Canonical endpoint overlaps are rejected during argument validation. Chain
membership is checked from the original S/E metadata before replacement reads,
equivalence checks or writes. Both values of `--skip-verify-ref` use the same
rule validity checks.

A reduction selects a chain's top. `A=X` verifies that X represents the full
`[A, lowers...]` view, installs X and clears the lower list. `A` generates that
result automatically. `any` applies automatic reduction to the current memory
and each device's complete explicit chain. A self-bound root uses the source E
ref as its top selector and keeps its generated payload inside the new E, with
`self` preserved. The source S ref selects its embedded memory; its existing
execution state accompanies the new memory payload. EROFS and writable upper
remain separate devices, as do individual data disks.

An explicit memory reduction target may be a Snapshot or a bare memory stream.
For equal-size targets the reader uses the selected carrier's role and payload
boundary when available, including the metadata of a Live Holder. A memory,
image or overlay payload occupying the entire stream can contain any bytes,
including a ZIP. For an untyped stream the reader checks the ZIP footer and
bounded directory for the ordered Snapshot entries. A Snapshot must open and
match the requested memory capacity even with `--skip-verify-ref`. A bare
stream keeps its existing file format.

The plan resolves scopes, validates configuration/roles/capacities, tracks all
explicit matches and proves requested replacements before writing dependencies.
Default equivalence first compares usable trusted payload commitments, then
streams size, Hole/Present layout and present bytes when needed. Explicit Zero
and stored zero bytes are equivalent; Hole retains transparent lower-layer
semantics. `sandbox_ref` equivalence also checks non-reference configuration and
each device's effective view. Different Manifest keys across encryption domains
can represent equivalent content.

`--skip-verify-ref` transfers the equivalence assertion to the caller. New input
identity, authentication, schema and applicable capacity checks remain active.
It permits a known replacement or explicit whole-chain target to repair
unavailable old refs. Automatic reduction reads its input layers to build the
result. Unmatched selectors and contradictory rules return errors before any
output is created.

```bash
sandbox-ctl publish --replace-ref "$OLD_BASE=$NEW_BASE" "$SNAPSHOT_REF"
sandbox-ctl publish --reduce-ref "$TOP_REF=$MERGED_REF" "$ROOT_REF"
sandbox-ctl publish --reduce-ref=any \
  --to-ref-location archive=file:///srv/artifacts "$SNAPSHOT_REF"
```

Located output uses an available carrier identity directly. A generated or
Manifest source without one is streamed to compute identity, then reread with
fixed source/codec settings directly into its final content-addressed path.
Payload uses bounded working buffers; only bounded tails and format metadata
are retained. Dependencies complete before the new root. Existing targets are
fully validated, errors preserve old roots, and source close errors are
reported. A final-file writer's close error can recover through successful
reopened verification under the [named-location contract](#named-output).
Published results have valid bindings independent of transient input-Bundle scope.

<a id="publication-report"></a>

### Publication result report

The operation determines the result schema. Use the result's designated field
as the next operation's input; the enclosing JSON object is not itself an E/S
reference or a DiskV1 description.

| Operation | Success stdout | How to consume it |
| --- | --- | --- |
| `export --json` | `sandboxRef`, `removedRefs: []` | Use the E with `run --from` or `publish` |
| `snapshot --json` | `snapshotRef`, paired `sandboxRef`, `removedRefs: []` | Use S with `run --restore`; E alone cold-starts its captured disks/configuration |
| Whole-machine `checkpoint create --json` | The corresponding capture fields plus `checkpointId` | Retain the checkpoint directory and publish or reopen the selected root |
| `export --disk NAME` | Bare DiskV1 JSON, with or without `--json` | Save it beside local output carriers; pass its filename to `disk bind --disk-spec` or `publish` |
| `checkpoint create --disk NAME --json` | `checkpointId` and `source` | Pass the managed `.disk-checkpoint` path in `source` to `publish` |
| Ordinary E/S `publish --json` | The publication report described below | Save `sandboxRef` or `snapshotRef`; inspect reference groups separately |
| Single-disk `publish` | `{disk, refs, diskRefs, removedRefs}` JSON, with or without `--json` | Extract `disk`; the envelope cannot be passed directly to `disk bind` |
| E/S `publish --live --json` | One ready report, adding `live` and optional `liveRefs` | Supply the matching receiver-local route and keep the service alive until reception completes |
| Single-disk `publish --live` | Disk publication envelope plus `live` and optional `liveRefs`, always JSON | Extract `disk`, supply its receiver route, and track reception separately from bind completion |

Local capture uses `CaptureReport`, without a `refs` flag, and always emits an
empty `removedRefs`. This is a separate schema from publication's `refs:false`
result, which omits `removedRefs`. For example, a local E capture is
`{"sandboxRef":"file://<digest>.sandbox@digest:<digest>","removedRefs":[]}`.
The angle-bracket values are explanatory placeholders, not valid identities.
Use `--json` for automation; ordinary E/S capture's human output includes labels
and timing lines rather than a bare root reference.

For a basename-only E/S result, preserve its identity suffix and supply the
source directory separately. For example, after assigning the returned
`sandboxRef` to `E`:

```bash
sandbox-ctl publish --source-dir /srv/sandbox-captures \
  --manifest-config /etc/sandbox/manifest.yaml --json "$E"
```

A reference with `@location:NAME` instead needs
`--ref-location NAME=file:///absolute/path` at each consumer. `manifest://` dependencies need the
corresponding Manifest storage and customer key. Copying a root string alone
does not copy its dependencies. Managed checkpoint roots additionally depend on
their local version/holder records until portable publication completes.

For E/S, `publish --json` and the `upload-snapshot --json` alias emit exactly one
success JSON object after publication and validation complete, and the publisher
and storage resources close successfully. Recovery of a final-file writer's late
close error happens within file publication; these command-level resource close
errors still fail the command. Progress stays on stderr; `--quiet` suppresses
progress and does not change the result.
For ordinary E/S publication without `--json`, stdout is the single final root
reference followed by a newline. An output write failure is a command failure.

Sandbox E:

```json
{"refs":true,"sandboxRef":"manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sandboxRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":[]}
```

Snapshot S:

```json
{"refs":true,"snapshotRef":"manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","snapshotRefs":["manifest://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],"sandboxRef":"manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sandboxRefs":["manifest://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],"removedRefs":[]}
```

`refs:true` supplies every applicable complete reference set. `sandboxRefs`
contains final E and every immutable root/data-disk layer, including attached
Workspace disks; `snapshotRefs` contains final S and its memory parents. The
examples above have no retained parents. Arrays are sorted and unique, contain
their corresponding roots, and describe sets rather than recovery order.
Snapshot's `sandboxRef` is the E actually referenced by final S,
including a reused E or the selector of its chosen Bundle carrier. For example,
an E in the final located Bundle is `file://<carrier>.bundle@manifest:<E-key>@location:<name>`;
an E chosen from remote storage remains `manifest://<E-key>`. Equal content keys
in different carriers, locations or domains do not by themselves identify the
same reference. A complete report always includes `removedRefs`; an empty
difference is `[]`, never `null`. Completeness describes known metadata, not a
new check that every retained object is currently accessible.

`refs:false` retains only the required roots and omits `snapshotRefs`,
`sandboxRefs`, `diskRefs` and `removedRefs`. Even an empty or null `removedRefs`
is invalid in this form. Missing arrays do not describe empty dependencies or
an empty difference. A decoder accepts only the exact old S/E report shape
without `refs`, validates it under the old rules, then normalizes it to
`refs:false` and drops the old difference. Explicit false cannot use that
compatibility branch. Null/wrong-type `refs`, duplicate or unknown fields,
role mismatches and trailing output remain errors.

`publish --disk NAME --json SOURCE` returns `disk: DiskV1` plus `refs`, `diskRefs` and `removedRefs`, including anonymous `--output` targets. Local Disk refs retain basenames and identity selectors. Descriptor loading resolves them relative to the descriptor directory for internal reads without rewriting public output. Fully retained graphs need no Store connection or directory creation. Selecting a disk from S reads configuration and selected disk layers only, excluding memory and other disk payloads.

Ordinary single-disk export returns bare DiskV1, up to 1 MiB; single-disk publish returns the report envelope. Extract `disk` and save the descriptor in the output directory for bind. Anonymous E/S reports use `DecodeDirectoryPublishReport`; remote/token validation retains its original domain constraints.

`removedRefs` is the original topology minus the retained final topology within
the operation's existing parsing boundary. It includes only genuinely bound named-location or Manifest Store sources that leave the final topology. Private local file refs, local Bundle selectors, checkpoint IDs and unknown lookup bindings are excluded. Original config fields and
native lower lists are recorded before mutation. Final adopted and reused refs
count even when no object is written; a ref still used by another device or
output chain is excluded. Ordinary publication, replacement, all three reduction
forms, portable shortcuts, memo reuse and exact Bundle transfer use this same
operation-local accounting. Repeated publisher calls do not inherit old refs.
Historical S used as memory and historical E used as disk retain their existing
payload-only interpretation. `self` belongs to E and is not a separate ref.
Unchanged opaque branches retain their known boundaries without descendant scans.

With `--skip-verify-ref`, an old replaced ref is a leaf whether readable or
missing. Reporting never opens old E or its descendants to discover removals.
An unselected Bundle lookup alias without a known carrier is omitted from the
known old set; it must not be reported as a Manifest Store object.
An explicit native `(base=A, base_from_refs=[B,C])` still knows all of A/B/C,
including the explicit `--reduce-ref A=X` shortcut. Default verification may
reuse the original config it already parsed for equivalence. Reporting adds no
object scans, payload reads, digests or temporary payload files in either mode;
it keeps only bounded ref/binding metadata. Identity/authentication/schema/size
checks and disjoint replace/reduce legality are unchanged. Automatic reduction
still reads the data required to construct its result.

Every public unlocated file ref contains only its basename, preserving an
existing `@digest`, `@hmac` or `@manifest` qualifier. Absolute/relative directory
components, mount paths and traversal are never emitted, and reporting does not
invent a location or compute a missing identity. Named-location refs retain
their valid spelling. Comparison first uses the complete internal source scope;
basename projection happens only afterward, followed by public sorting and
deduplication. Callers supply the checkpoint directory externally. No path,
context, identifier or field-mapping objects are added to JSON, and diagnostic
stderr is never embedded in successful results.

The report does not delete objects or grant deletion authority. A Bundle
selector leaving the topology does not mean the physical Bundle is unreferenced;
other checkpoints, retained versions or sandboxes can still use it. Source
retention and garbage collection remain their owners' responsibilities.

The library retains `PublishResult.Role`/`Ref`, the paired `SandboxRef`, complete
scoped reference sets and the known difference; `result.Report()` produces the
safe public `PublishReport`. `ProcessStorage.PublishDisk(ctx, PublishDiskRequest)` returns the final DiskV1 and its report
metadata from one export, with `Report()` providing the public disk report.
Image-only `PublishSource(ctx, RoleImage, source)` callers are unchanged. For an
already assembled Snapshot, the caller supplies its known final E:

```go
result, err := publisher.PublishSource(ctx, artifact.RoleSnapshot, source, cfg.SandboxRef)
```

This opaque creation path uses the caller-supplied role and final E without
scanning the assembled source or opening its published dependencies. If its
S/E report is requested, it returns `refs:false` and omits all collections,
including `removedRefs`. The caller keeps ownership of the assembled source.

```bash
sandbox-ctl publish --json --quiet --to-ref-location release=file:///srv/sandbox-artifacts ./s1.snapshot
```

<a id="live-publish"></a>

## Live Publish

Live Publish exposes an already frozen E, S, DiskV1, or checkpoint before copying
its payload. The receiver fetches required metadata and demand reads immediately,
while receiving every reachable Live layer in the background. It uses ordinary
capture sinks and completion semantics: there is no additional fsync, durability
barrier, payload prescan, or completed-carrier reread. The source must already be
frozen; `publish --live` does not capture a running sandbox.

```sh
sandbox-ctl publish --live=dry-run --json SOURCE
sandbox-ctl publish --live=uds:/run/sandbox/live.sock --json SOURCE
sandbox-ctl publish --live=tcp:127.0.0.1:19090 --json SOURCE
sandbox-ctl publish --disk data --live=fd:3 --json SOURCE
sandbox-ctl run --from "$E" --enable-checkpoint \
  --live-from uds:/run/sandbox/live.sock
sandbox-ctl run --restore "$S" --enable-checkpoint \
  --live-from uds:/run/sandbox/live.sock --live-from U=tcp:node-c:19090
```

`SOURCE` is an existing E/S reference or path, a frozen `*.json` DiskV1 file,
or a managed `.disk-checkpoint` path. Use `--disk NAME` only when selecting a
named data disk from E/S; a standalone disk descriptor already selects its disk.
For basename-only source references, supply `--source-dir` with the capture's
actual directory. `--live=dry-run` prints the planned report and exits without
starting a service; its Live references are not ready for a receiver to open.

In the run examples, `E` is the ready report's `sandboxRef` and `S` is its
`snapshotRef`. Use the [standalone workflow](runtime.md#standalone-workflow) to
supply the existing kernel/runtime, customer key and host configuration as for
ordinary run/restore. Both peers use the same customer key for authentication.
Read the one complete ready line; waiting for the publisher to exit waits for
the service lifetime. JSON includes `live` and, when true, the exact sorted
`liveRefs` service inventory. Empty Live plans exit immediately. Service logs and
the default protected UDS address go to stderr. A bare `--live` leaves the next
argument as SOURCE; explicit values use `--live=...`. Directory destinations and
output `--mode` do not apply to Live. Ordinary publishing is unchanged.

`live://` identifies a frozen generation, not an endpoint. Optional `@source:T`
selects a receiver-local route; unqualified children inherit their parent's route.
Default and named `--live-from` entries accept UDS, TCP and connected FDs. Duplicate
names and distinct FD numbers referring to the same socket are rejected. No
resolver searches unrelated endpoints. A complete matching local binding or
verified local holder can satisfy an open without the original publisher.
`ProcessStorage.RequiredLiveSources` queries the routes needed by already known
refs without connecting to an external endpoint or creating a receiver; an online
root can reveal additional routes when opened.

Enable checkpointing with `run --enable-checkpoint` for cold start and restore.
New local checkpoints use tarstream E/S descriptors under the configured
`crypto.local` policy and versioned disk and memory DIFFs. `checkpoint create`
rejects `--mode`. Use `publish --mode` to select the format of newly generated files.

Automatic Live reception, including later BindDisk, defaults to local. To receive
directly into Bundle, prestart `holder --mode bundle` with the same checkpoint
directory, source binding and key domain. A default run reuses that provider
or its completed files without downloading or transcoding them.

The deprecated `run --checkpoint-mode=local|bundle` and SDK `CheckpointMode`
still require checkpointing and log one warning per instance. Even with the
old `bundle` setting, new E/S descriptors use local and follow local encryption
policy. Only automatic Live reception and BindDisk use the legacy choice.
New checkpoint Holders take no format argument. Older launchers may still
pass `holder --checkpoint-mode` for Live and for legacy unversioned memory,
including a memory member in a whole checkpoint. Versioned members keep DIFF.
Only Live accepts `holder --mode`. Supplying both options for Live requires
matching values. Conflicts fail before FD handoff or storage and network access.

Independent Holder processes outlive the run process while retained Live layers finish. Each completed layer switches independently; new reads do not wait
for older reads to drain. Only after the whole selected Live closure is complete
may the original publisher disappear. Store/location/runtime dependencies keep
their ordinary availability requirements.

<a id="unified-holder"></a>

### Independent Holder and content SDK

A foreground `sandbox-ctl holder` localizes content independently of run, restore
or BindDisk. It accepts exactly one source mode: one Live endpoint with a fixed,
complete list of same-source `--live-ref` values, one inherited frozen memfd, or
one committed checkpoint group with its complete inherited FD inventory.
It never adds objects to that process after startup.

```bash
# Supply every liveRefs entry from the publication report.
mapfile -t refs < <(python3 -c 'import json; print("\n".join(json.load(open("publication.json"))["liveRefs"]))')
args=()
for ref in "${refs[@]}"; do args+=(--live-ref "$ref"); done
sandbox-ctl holder --checkpoint-dir /var/lib/sandbox/demo/checkpoint \
  --live-from uds:/run/sandbox/live.sock "${args[@]}" \
  --manifest-config manifest.yaml --mode bundle --json

# The launcher has explicitly inherited one frozen read-only source as FD 3.
sandbox-ctl holder --checkpoint-dir /var/lib/sandbox/demo/checkpoint \
  --mem-from 3 --mem-ref "$MEM_ID" --manifest-config manifest.yaml --json
```

Run the consumer after reading the first complete ready JSON line; the Holder
continues in the foreground. A run/restore with the same BaseDir and Live root
can reuse its recorded source without an upstream argument. Reuse the actual
source directory and customer key. A ready line identifies the committed fixed
object set and connectable provider, not completion of all payloads or old VMM
cleanup. When all objects are already local, it reports `complete=true`,
`pending=0` and `provider=null` without starting a listener.

| Option | Contract |
| --- | --- |
| `--checkpoint-dir` | Required canonical protected directory; existing path and GC validation applies |
| `--live-from [NAME=]ENDPOINT` | Exactly one UDS, TCP or connected `fd:N` upstream in Live mode |
| `--live-ref REF` | Fixed same-source inventory; identical refs deduplicate, conflicting constraints fail |
| `--mem-from N`, `--mem-ref MEM_ID` | Exactly one inherited FD, N ≥ 3, and one exact committed frozen descriptor |
| `--mode local\|bundle` | Live reception only. Defaults to local. Reuses valid providers and completed carriers. |
| `--checkpoint-mode local\|bundle` | Deprecated. Retained for handoff from older processes. |
| `--manifest-config FILE` | Existing storage, customer-key and Secret Plugin configuration |
| `--resource-ctl`, `--resource-id H`, `--resource-from R` | All-or-none managed memfd group; forbidden for Live |
| `--json` | One ready line on stdout; diagnostics on stderr |

FD input requires the complete list before protocol bytes are consumed. Root-only
`run --live-from fd:N` is rejected: prestart the Holder with the publication
report instead. A connected stream is inherited by one Holder. Reconnectable
UDS/TCP sources may later start another fixed Holder for missing objects.
SDK launchers accept the complete inventory in `artifact.LiveOptions.Refs` or
`sandbox.LaunchSpec.LiveRefs`; an already known batch is not split into one
process per Open. Readiness-output loss checks exact records and process identity
before any new attempt. Automatic creation never overwrites a deletion tombstone.
Launchers pass the internal `--automatic` flag, reuse completed objects and live
providers, and recompute the missing fixed batch after a writer competition.
A direct Live Holder invocation can explicitly recreate a fully deleted object
under its writer lock; memfd identities cannot be reused. Independent FD source
aliases have independent binding IDs. Known roots/disks and duplicate kernel
sockets are checked before any FD is handed to a child.

SDK launchers carry the effective local encryption policy from
`NewProcessStorageWithLocalAccess` into the Holder, even when it overrides
`crypto.local` or no manifest configuration exists. The standard
`crypto.TarStreamCodec` must use the same customer key as the storage.
Custom in-process codecs, nil codec implementations and mismatched keys are
rejected before frozen-memory capture or connected-FD transfer; they are never
silently replaced with plaintext. Keys still travel only in the sealed inherited
configuration FD.

Direct users of `ProcessStorage.NewLiveOwner` must also set
`LiveOptions.RequiredRefs` from the roots and disks already known to their
caller. `Refs` is the complete inventory advertised by the same publication;
`RequiredRefs` is the independently known set used to detect an incomplete
inventory before a connected FD is consumed. Neither field asks the Holder to
discover more objects from a stream.

For example, after decoding the publication's `liveRefs` and constructing the
matching receiver inputs, pass the known host configuration and E/S root:

```go
owner, err := storage.NewLiveOwner(ctx, artifact.LiveOptions{
    Directory:        checkpointDir,
    Owner:            sandboxID,
    EnableCheckpoint: true,
    Inputs:           inputs,
    Files:            files,
    Refs:             liveRefs,
    RequiredRefs:     artifact.KnownLiveRefs(hostCfg, rootRef),
})
```

The variables above are caller inputs: `liveRefs` comes from that publication,
`inputs` and `files` describe its receiver-local routes, and `rootRef`
is the E or S reference being opened. Use the same source aliases in the
inventory, known references and routes. `KnownLiveRefs` includes the host root,
overlay and data-disk base, parent and diff-template references; it does not
open E/S artifacts to discover dependencies. Required Live references using an
FD must be present, including any known digest constraint. Keep the borrowed
files open until the call returns and handle `err` before using `owner`.

The launcher reserves each connected socket identity until its Holder child exits.
Closing the SDK owner handle does not permit handing that socket, or a duplicate
FD for it, to another Holder.

`sandbox.Run`, Runtime launch and `restore.Run` supply their known
configuration to this preflight automatically. Callers still provide the complete
publication inventory through `LiveRefs`. A missing FD inventory entry is a
preflight error; supply the complete report or prestart an explicit Holder.

A temporary metadata-publication failure retains an already prepared source;
equivalent metadata is checked under the owner/deletion gate without rewriting.
A successful save is not repeated when its subsequent local open fails. Each
completed object drains its own I/O and releases its own writer/file ownership,
even while another object in the batch is still receiving. Completed legacy
Live objects remain readable and collectible alongside new Holder records.

Consumers use `holder.Open`, `Source.ReadAt` and `Close`, with one abstract UDS
connection per object: `@kuasar.holder.<128-bit-instance-ID>`. The service
checks peer UID; the SDK checks protected provider PID, boot ID and start time.
Both require the same host network namespace and process-identity view.
There is no source FD transfer, reader token, RAM pin, or budget operation in
the content protocol. Local artifact and ordinary graph guards still protect
opened content.

Wire version 1 uses a bounded 64 KiB JSON header preceded by a little-endian
u32 length. SOURCE and LAYOUT bind metadata once. Layout pages contain a u64
logical start, u16 count (at most 1024), then u8 kind/u64 length runs.
READ carries only id/offset/length, at most 256 KiB; DATA identifies that request
in its JSON header and carries the raw binary body. At most 16 reads are in flight per connection.
Source I/O runs outside the frame write lock; frames never interleave.
Cancellation stops writing the caller's buffer while the SDK drains its owned
response buffer. IDs are not reused, and Close joins pending activity.

One authoritative completion commit precedes SOURCE notification. The SDK
switches to the ordinary local reader and drains old reads. EOF or lost notification
permits one reread of completion state; it does not poll, reconnect upstream,
restart a Holder, or redownload a missing committed file.
Transient save failures retry while their source is valid; output commit retries
do not encode again. One permanently failed Live object does not cancel another
valid slow object. Internal DELETE follows the [complete keep graph](#checkpoint-history),
rejects live readers, commits deleting before cancellation, and joins object I/O
without holding the global publication fence.

### Service lifetime

The listener starts accepting after the ready line has been flushed. These
options use Go durations such as `30s` and `5m`; every timeout defaults to `0`
(disabled). Choose them to allow the receiver to complete the intended transfer.

| Option | Scope and completion rule |
| --- | --- |
| `--max-sessions` (default `10`) | Maximum concurrent authenticated sessions; must be positive |
| `--timeout` | Admission window after ready; expiry closes admission while existing sessions finish |
| `--session-timeout` | Deadline for each session starting after authentication |
| `--init-timeout` | Deadline for the first successful authentication; expiry before one is an error |
| `--idle-timeout` | Exit after this idle interval with no active session, after at least one successful session |

`fd:N` serves one already connected stream socket and accepts only
`--session-timeout` from this group. Dry-run accepts none of these service controls.
With default timeouts a UDS/TCP publisher can keep running after a receiver
finishes; the owner must end the service when it is no longer needed. Read the
ready line while the process runs instead of capturing it with a command
substitution that waits for process exit.

### SDK binding and receiver progress

SDK `Runtime.BindDiskWithFiles` and `ctl.BindDiskWithFiles` accept a context,
`BindDiskRequest` and borrowed `[]*os.File`. `live_from` entries carry optional
`source` and trusted `binding_id`, plus exactly one `endpoint` or `fd_index`.
Endpoint entries use UDS/TCP; indices cover the received FD array exactly once.
Save `attempt_id` (from `ctl.NewBindAttemptID`) and `expected_run_id` for retries.
A direct retry after cancellation can start a fresh receiver under the same
IDs once the private receiver has retired. If reconciliation reports absence
or cleanup continues in the background, the old attempt is fenced for the run.
Use a new attempt ID after confirmed absence. An explicit size must also match
an already installed writer, including one whose slot adopted its capacity.
Done acknowledges the installed topology, not background completion. A known
binding can be reused or reauthenticated with a replacement connection without
creating another receiver or writer. Network preparation runs outside capture.

`LiveOwner.Status` reports each layer's source, binding, phase, byte count,
timestamps, attempts and last error. A local write failure leaves network-backed
foreground reads available; ENOSPC retries are bounded. Incomplete records remain
incomplete. Missing proof or a missing recorded carrier is an explicit error,
never repaired by scanning files or silently downloading the layer again.
Checkpoint cleanup honors reader pins and removes only recorded unretained Live
carriers in its own receiving directories.

<a id="portable-config"></a>

## PortableSandboxConfig

The sole portable filename is:

```go
const SandboxRuntimeConfigName = "sandbox.runtime.cfg"
```

The same canonical bytes are written to:

```text
<run_dir>/sandbox.runtime.cfg
.sandbox trailing ZIP/sandbox.runtime.cfg
```

Example using portable schema V1:

```yaml
version: 1
resources:
  capacity: { cpu: 2, memory: 2GiB }
  allocatable: { cpu: 1.5, memory: 1536MiB }
network:
  enabled: true
  interface: eth0
boot:
  kernel: file://vmlinux@digest:<digest>
  runtime: file://sandbox-runtime.bundle@digest:<digest>
  cmdline: "console=hvc0"
  root:
    base: file://root.erofs@digest:<digest>
    overlay:
      base: self
      base_from_refs:
        - file://parent.overlay@digest:<digest>
  disks:
    - name: data
      base: file://data.overlay@digest:<digest>
launch:
  exec: /usr/bin/app
  args: [serve]
  env: { MODE: production }
  restart: never
mounts:
  - { target: /data, type: disk, source: data }
files:
  - { path: /etc/app/config, content: "portable" }
init:
  - { exec: /bin/sh, args: ["-c", "prepare-data"] }
metadata: { workload.kind: api }
```

The reader accepts portable versions 1 and 2. Projection writes version 1 for
the fields above and selects version 2 when disk extensions are present:

| Version 2 field | Meaning in a captured artifact |
|---|---|
| `boot.disks[].slot` | Reserved device topology; omitted `size` adopts the bound disk capacity, while explicit `size` fixes it |
| `boot.disks[].binding` | Captured medium identity: `id`, `size_bytes` and `source_id`; absent on an unbound slot |
| `boot.disks[].pure_block` | The data disk graph uses pure block layers |
| `mounts[].subpath` | Directory projection within a data disk |
| `boot.disk_capabilities` | Recorded `disk_slot_v1`, `disk_mount_projection_v1` and optional `vhost_capacity_change` support |

A nonempty `subpath`, a slot, a binding, `pure_block: true`, or any
`disk_capabilities` object requires version 2; encoding these as version 1 is
rejected. Version 2 retains the same portable/host separation and limits.
An unbound slot has no medium graph; a bound slot records its actual capacity
and identity. See [disk configuration and binding](configuration.md#late-binding)
for declaration, capacity and mount rules.

Memory restore checks the captured capability evidence against the topology:
slots require `disk_slot_v1`; a subpath or multiple mounts from one disk require
`disk_mount_projection_v1`. Missing required evidence is an error.
`vhost_capacity_change` records notification support and is not required for
restore admission. Cold launch negotiates its own Guest capabilities, so an
offline-produced E does not need captured capability evidence. These version
rules belong to `sandbox.runtime.cfg`; the checkpoint metadata below has its
own version.

Portable content includes:

- `resources.capacity` and workload defaults in `resources.allocatable`.
- The `network.enabled/interface` topology facts.
- Kernel/runtime basenames and content identities.
- Boot cmdline.
- The immutable root/data graph, plus data-disk names, order, and mount topology.
- Persistent launch/plugin/mounts/files/init/metadata.

`launch.systemd` persists the cold-start policy. A missing field in an older E
means `off`. Launch/plugin environment values remain ordinary persistent
content; there is no private PATH-origin metadata or second provenance protocol.

Portable content excludes:

- Cgroup paths/fds/controllers, overhead, watermark, startup, `resources.diff_cow` policy, and `resources.network` QoS.
- TAP/TapFD providers, helpers, sockets, IP/MAC/hostname.
- The CH binary, run-root/base-root, and active diff paths.
- Manifest/customer keys, crypto secrets, access tokens, and ref-location host paths.
- Restore prefetch and host protocol timeouts.
- Stdio/forward endpoints.
- `ephemeral_files` and `launch.ephemeral_env`.

The snapshot's CH configuration may still contain the captured network limiter.
Restore replaces or removes it in the per-run configuration using the current
host [network policy](configuration.md#network-qos); it is not portable policy.

Local immutable refs must contain a basename and identity, for example:

```text
file://vmlinux@digest:<digest>
file://sandbox-runtime.bundle@digest:<digest>
file://<digest>.image@digest:<digest>
file://<digest>.overlay@hmac:<digest>
file://<digest>.overlay@digest:<digest>
```

The destination host resolves disk refs through actual paths, a source directory, or named ref-locations. Boot component policy depends on how the sandbox starts:

- Every cold startup uses the selected target kernel/runtime. A valid `<configured-kernel-path>.sha256` sidecar supplies kernel identity; when absent, the raw kernel is hashed once before CH starts. The runtime Bundle supplies its declared footer identity.
- Cold `run --from` and the SDK `RunSource.Apply` path derive a new C0 with those target identities and the actual runtime cmdline while retaining the source workload, disk graph and ancestry. Omitted `boot.cmdline` inherits E's extras; an explicit string replaces them, including an empty string to clear them. The new C0 and subsequent exports retain the selected extras without accumulating the source value. The source E is unchanged; its old boot identities do not constrain a new cold boot.
- Memory restore preserves the original C0 and resumes the captured kernel. It does not require, open, or hash an external kernel or read a kernel sidecar. Its external runtime must match C0 by **digest scheme and digest**; the serialized basename is only a lookup hint, so the configured file may have a different name.

The source-cold reprojection requires the original `LaunchSpec` returned by
`RunSource.Apply`; manually rebuilding its public fields does not recreate that
source proof. A manually supplied `PortableConfig` without that proof must still
match the target kernel's complete canonical ref and the runtime's content identity.
See [runtime_sdk.go](../pkg/sandbox/runtime_sdk.go).

For memory restore, runtime selection checks the explicit host path first. If preflight fails (including a missing, unreadable, malformed or identity-mismatched file), it tries at most the original runtime basename in that configured path's lexical directory, without following a symlink to choose that directory. Invalid references and cancellation do not trigger fallback. If all permitted candidates fail, only an all-missing/mismatched set yields `ErrRuntimeIncompatible`; malformed metadata and I/O errors remain errors rather than compatibility decisions. It does not add a lookup in Snapshot S's directory, scan other directories or download a runtime. The existing reference encoding and artifact schema remain unchanged. Runtime footer inspection validates the envelope and declared identity without scanning the EROFS payload; carrier metadata and configured content verification retain their own checks. See [source_identity.go](../pkg/sandbox/source_identity.go), [runtime.go](../pkg/restore/runtime.go), and the [runtime binding policy](runtime.md#restore).

<a id="encoding-limits"></a>

## Strict encoding and limits

Portable configuration uses deterministic YAML marshaling and strict known-fields parsing. The artifact reader rejects unknown fields/versions, duplicate keys, YAML aliases/merge keys, multiple documents, invalid refs, and noncanonical bytes. The schema parser alone accepts valid noncanonical YAML; `sandboxfile.Open` enforces canonical byte equality after re-marshaling.

Portable configuration limits (versions 1 and 2):

| Item | Limit |
|---|---:|
| Raw/decoded portable config | 1 MiB |
| `files` count | 256 |
| One inline file content | 256 KiB |
| Total inline file content | 1 MiB |
| Environment entries | 512 |
| Mounts | 128 |
| Init commands | 64 |
| Plugins | 64 |
| Metadata entries | 256 |
| Scalar bytes | 64 KiB |
| Refs per layer chain | 64 |
| Total artifact refs | 256 |
| Data disks | 8 |

These limits apply together: strict YAML's 64 KiB scalar-byte limit also applies to a file's inline `content` scalar; the separate 256 KiB per-file bound does not override it.

`<run_dir>/sandbox.runtime.cfg` is written using a same-directory temporary file, mode 0600, file fsync, no-replace rename, and directory fsync. The lifecycle baseline is write-once: any existing final path causes failure, even if its bytes would match. This is stricter than merely rejecting different bytes. See [portable.go](../pkg/config/portable.go).

<a id="source-binding"></a>

## C0, C1, and source binding

`C0` is the immutable portable baseline of one run lifecycle:

```text
explicit cold config + persistent fields + canonical identities
  - host-only - ephemeral = C0

E.sandbox.runtime.cfg + allowed persistent overrides
  + target kernel/runtime identities - ephemeral = new C0 for run --from

E.sandbox.runtime.cfg non-boot defaults + allowed persistent overrides
  + complete replacement boot - ephemeral = a new explicit-cold C0

S.sandbox_ref -> E.sandbox.runtime.cfg = unchanged C0 for run --restore
  (allowed restore host bindings apply only to the runtime configuration)
```

C0 is written in the run directory once complete launch inputs are known, before workload consumption; its bytes remain unchanged thereafter. A base runtime has no incomplete placeholder C0. The live runtime separately holds a nonserialized `RunSourceBinding`:

- The source E/root artifact corresponding to the current `self`.
- Root payload and optional image configuration.
- Resolved local path/source directory.
- Bundle reader/fetcher/source refs.
- Named ref-locations.
- Host-only disk bindings and current active diffs.

Memory restore additionally holds `MemorySourceBinding`; its Snapshot S identity and `from_refs` manage memory provenance only.

`C1 = Export(C0, disks at T)` is written only to a new E. `export --resume` and `snapshot --resume` do not change C0, active diffs, the lower graph, or memory parents. The same VM can therefore produce `E1@T1` and `E2@T2` while continuing to use its original C0 and writable diffs.

<a id="disk-provenance"></a>

## `self` and disk provenance

An ordinary portable graph must contain the reserved value `self` exactly once, and only at:

```text
boot.root.base
boot.root.overlay.base
```

Data disks and every `base_from_refs` list must not contain `self`. Three root relationships are valid:

```yaml
# Direct EROFS Sandbox E.
root:
  base: self
  overlay: {}

# E payload is the ext4 upper top.
root:
  base: file://root.erofs@digest:<digest>
  overlay:
    base: self
    base_from_refs: []

# Single-disk ext4.
root:
  base: self
  base_from_refs: []
```

`run --from` binds `self` to the current E payload through source binding. Selecting target kernel/runtime identities for the new C0 preserves this disk ancestry. When exporting C1, it first materializes C0's old `self` as the original source ref, then sets the new root payload position to `self`. This avoids a self-referential E digest cycle.

`run --from --replace-boot` creates no source binding. After reading non-boot defaults, the source E no longer participates in the run. The new active writable root layer occupies the sole `self` through ordinary explicit-cold projection. Later export/snapshot therefore does not treat the source E as a disk parent or dependency.

When a parent `.sandbox` occurs in a disk-ref field, it supplies only `Payload`:

- For an ext4 upper/lower layer or data disk, its `sandbox.runtime.cfg` and `config.json` are not adopted.
- For a root EROFS base, the block backend still consumes only Payload. The host may read optional `config.json` for image defaults, but never adopts the parent E's portable configuration.

The current E must explicitly list the lower/data refs it actually depends on. The publisher does not recursively traverse a parent E's configuration graph merely because the extension is `.sandbox`.

Local merging has two categories:

- Disk merging operates only on E's sparse disk layers.
- Memory merging operates only on S's memory layers.

Three-state sparse semantics remain `Hole`, `Zero`, and `Data`. Holes come only from authoritative metadata; scanning zero bytes must not invent holes.

<a id="sandbox-format"></a>

## `.sandbox` logical format

Three layouts are accepted. Ordinary payload layouts require exactly one `self`; the local disk Checkpoint layout requires zero.

Live ext4/sparse-root export:

```text
[root sparse payload]
[ZIP:
  sandbox.runtime.cfg
]
```

Top-level Sandbox E with a direct EROFS layout:

```text
[EROFS payload]
[ZIP:
  config.json
  sandbox.runtime.cfg
]
```

Local disk Checkpoint layout (no root payload):

```text
[ZIP:
  checkpoint.json
  sandbox.runtime.cfg
]
```

`checkpoint.json` is canonical JSON with `version`, `checkpoint_id`, optional
`generation`, `root: {diff_id}`, and `disks: [{name,diff_id}, ...]`. The reader
accepts metadata versions 1, 2 and 3. Terminal whole-machine capture writes version
3 with a required stable generation and holder group ID. Synchronous capture writes
version 2 when the portable configuration contains a slot, and version 1 otherwise. The disk list exactly
matches all portable data-disk names, including unbound slots. Names and nonempty
DiffIDs must be unique across the graph; an unbound slot has an empty `diff_id`,
while the root and every bound data disk require a DiffID. The capture ID is
1–128 UTF-8 bytes without control characters; a DiffID is 1–128 ASCII letters,
digits, hyphens or underscores.

New captures create one stable `generation` of 32 lowercase hexadecimal
characters. Ordinary readers accept older captures without it; Live Publish
requires a stable frozen identity for local checkpoint payloads.
No host path, second disk graph, disk capacity, `config.json`, or data payload is
accepted in this layout. The runtime config retains only the immutable graph;
the reader selects its zero-self parser from the enclosing layout. DIFF sources
resolve beside the actual local carrier, including a selected Bundle member.
Publish converts this layout back into an ordinary one-self E.

Image-to-Sandbox-E assembly locates the archive base of the original `EROFS + ZIP(config.json)`, preserves the EROFS prefix and validated `config.json` bytes, then rebuilds one canonical two-entry ZIP. `ZIP(config.json) + ZIP(sandbox.runtime.cfg)` is an invalid double ZIP.

The reader derives payload `[0, archiveBase)` from ZIP structure and does not trust a second `payload_size`. The strict ZIP contract requires:

- EOCD at logical EOF with an empty comment.
- No ZIP64 or multidisk ZIP.
- Exactly `{sandbox.runtime.cfg}`, `{config.json,sandbox.runtime.cfg}`, or `{checkpoint.json,sandbox.runtime.cfg}`.
- No duplicate, unknown, directory, or path-traversal entries.
- Store compression method.
- Fixed order, timestamps, and metadata.
- Bounded entry sizes.
- Matching CRC, local-header, and central-header values.
- Malformed/truncated inputs to fail before VM side effects.

An opened root exposes the following views; the actual type also carries parsed configuration and archive-boundary bookkeeping:

```go
type Root struct {
    FullStream    fetch.Stream
    Payload       fetch.Stream
    ImageConfig   []byte
    RuntimeConfig []byte
    Checkpoint    *Checkpoint
}
```

Payload is a section view preserving sparse `RunAt`/`ReadAt`. A shared close owner ensures that closing FullStream, Payload, or Root ultimately releases the carrier exactly once. Vhost sees only ordinary Payload, never the ZIP tail. A Checkpoint root additionally exposes parsed `Checkpoint` metadata; generic payload consumers reject it and require explicit version materialization.

A live Disk SnapshotView is an upper-only sparse delta. Its ext4-superblock offset can be a Hole, so not every live payload can be required to pass an independent ext4-magic check. The reader checks logical size, graph/self relationships, and the final composition. Direct EROFS payloads undergo strict EROFS logical-size/magic checks.

<a id="snapshot-format"></a>

## `.snapshot` logical format

Ordinary portable Snapshot S layout:

```text
[memory sparse payload]
[ZIP:
  config.json
  state.json
  snapshot.cfg
  memory.dirty  # optional
]
```

The complete V1 `snapshot.cfg` schema is only:

```yaml
version: 1
executor: kvm
sandbox_ref: file://<digest>.sandbox@digest:<digest>
from_refs:
  - file://<parent>.snapshot@digest:<digest>
```

The optional `executor` binds S and its memory parents to `kvm` or `gvisor`. Only omission defaults to `kvm`. The KVM writer continues to omit the field. Re-encoding preserves an explicit binding, including `kvm`. Older strict readers reject either explicit value. Upgrade readers before producing snapshots with this field. A KVM restore rejects gVisor state before opening the associated E.

`sandbox_ref` points to the E produced at the same freeze point. `from_refs` is the top-to-bottom memory-parent chain. S does not duplicate capacity, runtime, root/data graphs, launch, mounts, files, init, or metadata.

Snapshot ZIP and configuration are also strict, bounded, and canonical. `config.json` and `state.json` are each limited to 16 MiB, `snapshot.cfg` to 1 MiB, and `from_refs` to 64 entries. See [snapshotfile.go](../pkg/snapshotfile/snapshotfile.go) and [snapshot/config.go](../pkg/snapshot/config.go). Old disk-schema inputs return `unsupported snapshot format/version`; there is no dual-read, migration, or cold fallback.

<a id="memory-checkpoint-descriptor"></a>

### Node-local checkpoint memory descriptor

Named local fast capture uses a strict profile: a zero-length memory prefix,
followed by `config.json`, `state.json`, `snapshot.cfg` and
`memory.checkpoint.json`. Descriptor version 2 contains only its version and
MEM_ID. The exact `.holder/<sha256(MEM_ID)>.json` content record owns the immutable
logical size, content-identified M/D/R map, role, ordered internal parents,
working-set selection, capture identity and committed S/E pair. The external
`from_refs` suffix remains in `snapshot.cfg`. IDs are never reused; readers
do not scan for a latest or unique-looking match.

The independent existing image carrier holds the M/D/R bitmaps outside the
bounded ZIP. Ordinary dirty Data is M∩D; working-set Data is M. Zero is R\M;
everything else is Hole, with M taking precedence. D\M is not Zero.
Provider changes do not change content identity or duplicate mutable metadata
in S. Missing or inconsistent required records are errors, not empty layers.

One RecordStore publishes provider, completion evidence, errors, owned staging
paths and monotonic deletion under short metadata locks. It validates the
current owner before updates; payload I/O and waiting run outside those locks.
A complete record opens its exact cumulative memory DIFF version (or legacy file
carrier), without contacting an upstream, redumping, or rescanning payload bytes
to infer completion. New captures always merge local history; explicit merge_ref=false
is accepted and ignored for named checkpoints. Ordinary snapshots retain their policy. Missing or
corrupt committed output is an error. An unavailable pending provider is not
proof of content completion.

After the frozen object is committed, a startup failure keeps the only memfd
and its resource responsibility pinned while Holder startup retries with bounded
backoff. A registration response marked `resource_retry` keeps the original
process and lease; initial registration and reconnect use the same retry path.
Capture cannot resume, report terminal retirement, or finish Runtime cleanup until
ready evidence establishes independent Holder ownership or the retained source
has been localized. A failed ready channel does not authorize another child while
the original child is still alive.

If the child has exited, the launcher first resolves its exact Split replay.
Only a confirmed uncommitted Split permits a replacement with a fresh CID. An
unknown result preserves the old replay key and frozen FD. If Split committed,
the producer localizes a duplicate of its retained FD through the ordinary Holder
Runtime before cleanup, under the existing R/H responsibility; it does not split
again or bind the old CID to another process. This failure recovery can delay
capture completion until localization finishes.

Content records contain no resource balance, release acknowledgment or
RAMReleased field. The coordinator keeps CID accounts outside checkpoint
directories. Legacy descriptor version 1 and completed capture records remain
readable at the ordinary file boundary only; active legacy responsibilities must
be drained before the matched upgrade.

See [Checkpoint Holder](checkpoint-holder.md) for group readiness, ownership,
retirement, shared memory versions and upgrade/rollback requirements.

Both local tarstream and Bundle capture can carry this profile. The local Bundle
adapter commits each small descriptor/map and later payload as an ordinary
immutable Bundle with an existing `file://...bundle@manifest:<key>` selector;
portable export retains its existing planned Bundle behavior.

The common artifact reader exposes the node-local graph as one memory layer.
It adapts the holder to `sparse.Source` and reuses `CaptureMemory`, `DirtyMemory`,
`SelectMemory` and `fetch.NewLayered`. Candidate addresses remain separate from
selected values; historical selection boundaries and the ordered parent suffix
are preserved. No checkpoint-specific interval index is constructed.
Each opened graph keeps at most eight physical carrier FDs in its checkpoint
file pool, separate from existing tarstream/Bundle parser metadata. Reopening
checks the original file identity. Unified objects use their object reader guards
to protect local maps and payloads across reopening and provider switching. Other
carriers require an existing directory GC pin. The eight-slot bound covers payload
carriers, not the per-object reader lock descriptors. Pool registration never
creates that protection protocol: external sources,
including LocalDescriptors without an existing lock, keep their original
FD/mmap ownership and remain readable after unlink. A later-created lock does
not change that graph's decision. Closing joins file-switch readers, closes the
pool, and then releases the directory pins.
Portable publication of an execution root preserves the capture semantics:
dirty capture combines current changes with eligible dirty history; working-set
capture retains only the current working set in top W and emits compacted dirty
history as one H before the unchanged external `from_refs` suffix. This H uses
one of the existing 64 parent slots. Fast capture validates that prospective
configuration before holder preparation or guest freeze, as synchronous capture
already does; W plus H plus 64 external parents is rejected without committing
the capture or opening those external parents.

When a node-local object is used as a memory lower/import, ordinary publication
and rewrite instead emit one portable S with its complete visible values and
dirty candidate union. That lower occupies exactly one external reference
position, regardless of its internal history. It does not change the current
execution root's working-set coverage. An explicit root reduction, including
`--reduce-ref=any`, may read and merge the original external chain with the local
view directly. This provides a repair path for an existing W/H object whose
portable expansion would exceed 64 entries; ordinary publication continues to
report the capacity error. Ordinary missing-`memory.dirty` compatibility remains
unchanged.
Portable publication and rewrite, including portable Bundle output, materialize a standard S and do
not copy the descriptor as if it contained memory. Older readers reject the
local profile; the new reader continues to accept ordinary snapshots.

<a id="memory-dirty"></a>

### Optional `memory.dirty` metadata

A canonical ordinary Snapshot S has three entries, or appends `memory.dirty` as the fourth
entry after `config.json`, `state.json` and `snapshot.cfg`. `snapshot.cfg.version`
remains `1`; this metadata does not create another snapshot configuration schema.

`memory.dirty` begins with the following 16-byte header. All integer fields are
little-endian; the following bitmap uses low-bit-first ordering within each byte.

| Byte offset | Width | Field | Required value |
| --- | --- | --- | --- |
| `0` | 4 bytes, uint32 | `encoding_version` | `1` |
| `4` | 4 bytes, uint32 | `page_shift` | `12` (4096-byte pages) |
| `8` | 8 bytes, uint64 | `memory_size` | Exact logical memory-payload size in bytes |
| `16` | `ceil((memory_size / 4096) / 8)` bytes | Dirty bitmap | One bit per logical 4 KiB page |

For a present entry, `memory_size` must be positive, divisible by 4096 and equal
to the authoritative memory view's size. The entry length must equal
`16 + ceil((memory_size / 4096) / 8)` exactly and must not exceed 64 MiB.
Unused high bits in the last byte must be zero. A set bit may cover only explicit
Data/Zero: overlap with any Hole, including a partial-page Hole, is invalid.
Coverage validation scans the sparse map without reading memory payload bytes.
The complete canonical ZIP, including the other entries and every ZIP header,
must independently fit the existing 64 MiB tail budget; the bitmap's own limit
does not reserve that much space for it.

An **absent** entry means all explicit Data/Zero is dirty. A **present all-zero**
bitmap means none is dirty; the two cases are not interchangeable. Restore reads
the full layered Memory in either case. These labels guide capture/history
selection, not which bytes constitute the restored address space. New readers
accept the canonical three- or four-entry layout; old readers are promised only
their original three-entry graphs.

The complete artifact reader validates canonical ZIP metadata and CRCs, the
bitmap encoding and unused bits, and its sparse coverage. `ReadConfig` is the
bounded metadata path for keep-graph selection: it validates the three/four-entry
layout, limits, local/central headers, `snapshot.cfg` CRC and the dirty header's
geometry without fetching the bitmap body, CPU/state bodies or memory payload.
It is not a substitute for complete artifact validation. The authoritative code
is [dirty.go](../pkg/snapshotfile/dirty.go), [snapshotfile.go](../pkg/snapshotfile/snapshotfile.go)
and [config.go](../pkg/snapshotfile/config.go). Capture, candidate selection,
relabeling and budget fallbacks belong to [memory history](memory.md#checkpoint-changes).

<a id="capture-graph"></a>

## Output graph and commit point

Running export graph:

```text
data/lower disk artifacts first
              |
              v
          Sandbox E last  <-- operation root / alias commit
```

Memory snapshot graph:

```text
disk dependencies -> Sandbox E -> Snapshot S
                                  ^ operation root / alias commit
```

The Snapshot Bundle's root Manifest is S; the Export Bundle's root is E. E, data/lower Manifests, and S's memory dependencies belong to one planned Bundle graph. Before emitting the metadata prefix, the writer must complete admission, ordered source selection, parent copying, and the ref-replacement plan.

<a id="capture-provenance"></a>

### Disk and memory provenance

```text
Disk provenance:   C0 + RunSourceBinding -> E/C1 disk graph
Memory provenance: MemorySourceBinding   -> S/from_refs
```

These use separate schemas. Re-snapshot can merge disk layers and memory layers independently; an old `SnapshotConfig` cannot be used to modify both graphs together.

Snapshot/export dependency planning materializes only node-local dependencies that lack portable provenance. Remote `manifest://` refs remain unchanged, as do already located file refs. If a logical Manifest comes from a located Bundle, its ref becomes that Bundle's canonical located `@manifest` selector. Consequently a Manifest-backed immutable root image is not duplicated as a new `.overlay` every time a snapshot is saved or published, and located parent chains are not copied into the new publication directory. Unlocated local tarstream/Bundle dependencies are validated before freeze and materialized when the destination does not already own them so the portable root does not depend on the calling node's private paths. Immutable root carriers materialize as `.image`; only root/data writable layers that must be retained as separate dependencies materialize as `.overlay`. The current writable root top is carried by Sandbox E's payload and does not produce another `.overlay`.

When exporting one disk from a holder-backed checkpoint, the publisher pins the group and opens only the named disk. It can read frozen data from the holder while replay is in progress and use the committed version once available. Checkpoints without a holder still require a local version.

Single-disk export follows this same provenance rule for published pure block layers. Its `DiskV1` preserves their immutable references and lists any newly materialized layers in order; directory output preserves existing private carriers and uses mode for newly generated payloads; any output Bundle contains only layers that need publication. Existing published parents remain in their original locations, so consumers still need those locations and their keys. Private checkpoint versions and unpublished Bundle members are materialized before the source sandbox can be removed. See [disk export and binding](configuration.md#late-binding) for the CLI and the capacity, legacy-format and layer-limit cases that require source reads.

<a id="checkpoint-history"></a>

### Managed checkpoint history and selective cleanup

Memory selection is defined by [checkpoint memory changes](memory.md#checkpoint-changes); the exact `memory.dirty` format belongs to the [artifact schema](#memory-dirty).

The prefix belongs to the current sandbox's canonical `BaseDir/checkpoint`.
Selection uses complete source bindings and physical Bundle membership before
comparing paths. A named location or external template is a boundary even if its
files are on this host, including a mapping to the same pathname. The boundary
and remaining lower refs preserve their order. Local tarstream, Bundle, and mixed
carriers follow the same rules. Writable disk chains always absorb their eligible
same-device local prefix, independently of the memory flag; immutable EROFS bases
remain separate from ext4 uppers. Data and opaque Zero override lower layers;
Hole falls through. Historical reads use host artifact streams, never the guest
memfd, and therefore do not enlarge the captured working set.

Ordinary capture composes history before guest freeze and streams it into the final sink. Named local fast capture records the internal parent graph and defers this materialization to portable export. It
uses `fetch.NewLayered` and sparse runs without a full-image buffer or intermediate
image copy. Local output reuses dependencies already owned by that checkpoint through their
physical selectors. Bundle output keeps its existing member-copy publication path. New history has a new content
identity; the old source remains valid through sink commit/close and database
commit. Failed capture or database commit cannot authorize old-file deletion.

After a managed Pause commits its exact S/E pair (or E-only root), the lifecycle
owner retires normal execution and invokes selective cleanup only after its reader fences permit deletion. A pending memory holder retains its unit, resources, map and internal dependency graph; it is not killed by normal paused-run cleanup. Generic FileSink output, arbitrary `--output`, independent
`snapshot --resume`, and shared build inputs confer no cleanup rights. The
sandboxer artifact library interprets the keep set; conductor supplies ownership,
paths, the committed pair, and the existing lifecycle fences through the
short-lived `node-ctl checkpoint-cleanup` tool. Portable Export continues to use
its stored pair without reading artifacts. No token, public result, base format,
or persistent cleanup schema changes.

For local disk Checkpoint E, the keep plan also records its exact DIFF versions.
The current E and each explicitly retained E contribute disk versions. The caller
may pass additional immutable E or S/E pairs through `artifact.Checkpoint.Retain`;
cleanup unions their file and DIFF-version dependencies with the current pair.
All pairs are normalized and validated before any deletion. Fixed `.sandbox` and
`.snapshot` aliases still follow only the current pair. Retaining an ancestor S
for memory alone does not retain that ancestor's disk Checkpoints. Cleanup obtains the directory
owner, validates the complete keep set, deletes unused versions in batches, and
retires DIFFs not needed by that set through the metadata backend. Existing read
pins defer physical reclamation. It does not open an active Disk or decrypt
guest pages. A keep-plan or identity error prevents this mutation.

The keep set contains current and explicitly retained S/E, memory-history carriers, and their disk,
upper and immutable-base carriers, including reused files. A historical S's old
E is not a disk dependency. Any needed Bundle member retains its whole physical
carrier. Source/location binding precedes basename comparison. Selection reads
only bounded current metadata and Bundle indexes, not old candidate payloads or
full-image digests; Snapshot CPU/state bodies are not needed by this operation.
Any keep-plan or reader-close error prevents all deletions. Kernel/runtime basename
identities bind host-supplied boot files and are not checkpoint payload edges.
If a `from_refs` memory lower is a recorded node-local memory object, its exact
carrier digest and inode identify the map, payload, capture record and internal
parent graph to retain, including through a named location. Ordinary lowers stay
opaque. A lower's historical execution, disk and external memory configuration
does not add recursive dependencies. New captures are enumerated from `.holder`
content records; recovery and GC validate the complete content graph. Legacy
`current-memory.json` is only a location hint for completed legacy captures.
Resource accounting independently enumerates CID accounts.

Bundle candidate locations are resolved only when the existing selector visits
that source: current Bundle first, then ordered refs, then remote. A current hit
does not require unused locations. Unavailable candidates may fall through;
malformed candidates and failures in a selected source remain errors. A complete keep plan is required; the current root may be empty or portable.
Retained historical roots never become the current aliases.

The checkpoint directory must resolve to itself without symbolic links in any
path component, including its ancestors. Configure the sandbox base directory
using its physical canonical path; rejecting links inside the directory is a
separate protection and does not make a symlinked base path supported.

Only direct entries in the verified exclusive checkpoint directory are eligible:
64 lowercase hexadecimal digest/key names with `.snapshot`, `.sandbox`,
`.overlay`, `.image`, or `.bundle` must be regular files; capture partials must
exactly match `<producer-SandboxID>.<kind>.<uint32-decimal>.partial` (including
`bundle`, no leading zeros except `0`); fixed `<sid>.snapshot`/`<sid>.sandbox`
aliases and `.<sid>.<role>.<32-lowercase-hex>.tmp` must be symlinks with the
producer's basename target convention. SandboxID is not PathID or StableID.
Unknown names, other SIDs, prefix collisions, malformed lookalikes, directories,
and unexpected symlinks remain untouched. Incomplete partial contents need no
validation. A fixed alias is current only when it names the corresponding committed
S or E carrier. An E-only root retires its old S alias even when E retains the
same Bundle. Snapshot capture commits the S alias only; its E identity comes from
the stored pair, without requiring an E alias. Cleanup unlinks recognized aliases themselves and never follows
symlinks or recursively removes the directory; directory-fd operations keep
unlink confined if paths race.

A committed Pause remains successful if cleanup fails. If a memory reader pin
prevents the exclusive collection lock, `CleanupCheckpoint` returns
`artifact.ErrCheckpointMemoryReadersBusy` after logical backend revocation;
pinned physical files remain unchanged. The managed owner may defer this collection and finish ordinary paused
runtime cleanup without waiting for the memory save. The run-end worker retries
paused collection after R0 cleanup and runner fencing; content completion permits
later collection independently. This also applies when RunDir ownership has
already been cleared.

For other cleanup failures, the last durable RunDir ownership marker remains until
checkpoint cleanup and ordinary paused cleanup succeed. The existing worker
retries with a freshly loaded current source under the SID lifecycle lock,
including after restart. Active or detached exports keep
their read fence; cleanup never waits for an export while holding the lock it
needs. Resume/Wake/Exec obey the existing pending-cleanup admission contract.
Missing candidates count as finished; permission, I/O, and identity errors retain
retry ownership. The deferred-collection result does not authorize hard deletion
or release of a memory holder. Ordinary Kill and terminal BuildBaseDir deletion
retain their existing finalizers. Shared/external artifacts are never reclaimed
by this step.

`artifact.Checkpoint.Retain` must be an explicit complete set; nil means unknown
and is rejected. Callers retain their external registry fence throughout the
operation; DirectoryOwner alone cannot protect external registrations. Backends
needed by descendants cannot be revoked. Durable parent publication and deletion
share `.checkpoint-sources.lock` in every source directory, acquired in canonical
path order. An existing reader permits continued reads, not new durable edges
after revocation.
Ordinary captures need not create an unused checkpoint destination; actual local
parent directories still participate in this fence even when that destination
does not yet exist.

A running instance adds its current disk E and its memory dependencies separately.
Restoring an older disk version can materialize a new E while RAM still comes
from the selected S; these are not a new S/E pair. Trusted `MemoryRefs` retain
only the memory graph and never promote historical execution/disk configurations.

Unified content records use version 1; the compatibility CaptureState projection
uses lifecycle version 4 and never becomes a second writable content authority.
New S descriptors use version 2 and an exact MEM_ID. Old completed file records
are readable, but old active FD/RAM-pin responsibilities block upgrade.

Public checkpoint deletion first withdraws the name and quota slot. Open typed
views and descendants remain valid. Internal content DELETE is a separate final
step after the caller supplies a complete keep graph: current and retained roots,
memory parents, Live imports, bound disks, Bundle membership and opening-reader
guards all participate. The background owner is not itself a graph root.

Deletion takes the publication fence, validates that graph, acquires an object
deletion guard and durably marks deleting. New opens, retains and completion
commits are then rejected. The fence is released before RPC, cancellation or
waiting for writer/source I/O. Raw DELETE without the committed intent is
rejected. Another object's reader does not prevent deleting this unreferenced
object. Existing readers of this object return IN_USE rather than being killed.

Cancellation joins the exact writer and source reads, removes only registered
task-owned staging/candidate outputs, and commits deleted. Shared blobs remain
subject to ordinary graph GC. Completion, progress or error updates by a stale
owner cannot overwrite deleting/deleted. Restart/GC resumes an intent committed
before RPC or a candidate written before completion commit. Once deletion starts,
cleanup retries do not reopen the upstream or restart saving. Resource release
remains an independent CID transaction outside the content directory.

<a id="secret-plugins"></a>

## Customer keys from Secret plugins

`MANIFEST_KEY` and `manifest.key` accept either a 64-character hexadecimal
customer key or a Secret plugin reference. `MANIFEST_KEY` retains precedence.
The reference stays as text in configuration and the process environment;
accelerator SDK resolves its actual 32-byte key when artifact access needs it.

```bash
export KUASAR_SECRET_PLUGINS='kms::/run/secret-broker.sock:cache_ttl=30s:cache_size=4k'
export MANIFEST_KEY='@kms/tenant-a/manifest-v1'
```

The broker socket must be accessible to the host process running
`sandbox-ctl`, including through any container mount boundary. Configure its
environment before starting that process; no broker socket or customer key is
needed inside the Guest. YAML references must be quoted, for example
`key: "@kms/tenant-a/manifest-v1"`.

The SDK splits a reference at its first `/`. The remaining key is opaque and
keeps further `/` or `_` characters; it cannot contain a colon or whitespace.
An unknown plugin or failed resolution is an error and never selects the
configuration-file key as a fallback. Content IDs and artifact references such
as `manifest://...` keep their existing syntax.

Each `ProcessStorage` resolves its customer key at most once and keeps that
result for its Manifest, Bundle, local/ref tarstream and DIFF access, including
borrowed views and checkpoint saving. The plugin's cache TTL controls future
SDK resolutions; it does not rotate an existing storage object's key. Use
stable, versioned secret names and retain the corresponding key while its
encrypted artifacts are needed. SDK embeddings continue to supply a scoped
resolver through `NewProcessStorageWithCustomerKey`.

<a id="artifact-publication"></a>

## Local and named-location tarstream encryption

The two policies use the same customer key and have independent defaults.

```yaml
crypto:
  local: off
  ref: required
```

`crypto.local` controls local working files, active DIFFs, checkpoints and local materialization. The default, `off`, reads and writes plaintext. `auto` reads plaintext or authenticated ciphertext and encrypts new local output. `required` also rejects plaintext local inputs. Private checkpoint materialization files stay in the local domain until published.

`crypto.ref` controls tarstreams actually read from or written to named ref locations. Its default is `auto` regardless of `local`. Keeping an already-published dependency reference unchanged is not a read and does not apply a new crypto policy to that parent.

| `crypto.ref` | Read plaintext | Read ciphertext with the correct key | New tarstream |
| --- | --- | --- | --- |
| `off` | Allow | Reject | Plaintext, `@digest` |
| `auto` | Allow | Allow | Encrypted, `@hmac` |
| `required` | Reject | Allow | Encrypted, `@hmac` |

With the example above, a VM can capture a plaintext local checkpoint, publish encrypted E/S tarstreams, restore them with the same key, and write new plaintext local DIFFs. Without a config file, `sandbox-ctl publish --to-ref-location` uses `ref: auto` and requires a valid `MANIFEST_KEY`. Supply the same key to config-free `info` and `run --from` or `run --restore` when opening the named ref. A missing or incorrect key, authentication failure or identity mismatch fails the operation. SDK callers supply their own resolver through `NewProcessStorageWithCustomerKey`.

On upgrade, existing `local: off` installations need a key for new named-location publications. To keep the old publication policy, explicitly copy the former `local` value to `ref`. In particular, set `ref: required` to reject plaintext when reading named-location files after upgrading from `local: required`. Enable this field with a sandboxer version that implements it. Older loaders may accept the YAML and ignore the field.

Publication preserves already-published disk and memory parent references without opening or checking their files. This applies to ordinary E/S publication, Bundle publication and direct `PublishSource`; it does not require parent location mappings, parent availability or parent keys solely to keep those references. Publication does not validate or migrate the whole historical graph. Actual reads still enforce the configured crypto policy and expected identity, including reads needed to materialize a checkpoint, transform a source, or inspect the selected E for its checkpoint metadata. New or colliding targets still undergo complete stream verification. Manifest and Bundle keep their existing encoding, authentication and exact-copy rules; carrier reads required by their source selection and transfer remain necessary.

Reusing an existing output file at the publication target requires revalidation of its role, logical size, content identity, and complete stream. Local output and named ref-location commit strategies are deliberately separate. Artifact capture/publication defines logical completion, not stable-storage durability. Local output relies on complete writes, checked `Close()`, content-addressed no-replace rename, and atomic alias rename. Named locations rely on exclusive creation, checked `Close()`, final-path reopening/full verification, and path-identity checks. Neither artifact-publication path explicitly flushes files/directories; physical writeback depends on the filesystem/storage implementation. This differs from the fsynced run-directory C0 write in [Strict encoding and limits](#encoding-limits).

<a id="local-output"></a>

### Local output

For `snapshot/export --output`, `FileSink` writes a unique same-directory temporary file, completes all writes and checks `Close` errors, then uses `renameat2(RENAME_NOREPLACE)` for an O(1) final commit. `BundleSink` likewise commits a complete Bundle with an atomic no-replace rename. Neither path rereads and copies the entire artifact merely to commit it. After root success, a semantic alias is updated with a random temporary symlink and atomic rename. Alias targets and existing entries use `NOFOLLOW`/`lstat` checks that fail closed, refusing to replace regular files or directories with symlinks. Complete writes, checked `Close()`, and atomic rename define commit; there is no explicit artifact file/directory fsync. Local output therefore requires a node-local filesystem with these atomic rename and symlink semantics.

<a id="named-output"></a>

### Named ref-location

`publish/upload-snapshot --to-ref-location` does not reuse `FileSink` or `BundleSink`. A tarstream carrier's marker records payload boundaries and a payload commitment. Reading the complete carrier verifies that declaration against payload bytes; opening the carrier already exposes its declared identity. When only E/S's dense metadata tail changes, the carrier combines the old payload commitment with the new tail to derive a new identity in O(tail) work. It does not read GiB-scale payloads just to derive this value or first encode to `io.Discard`. After obtaining the carrier's scheme/digest, the location target creates `<digest>.image|overlay|sandbox|snapshot` directly with `O_CREATE|O_EXCL`. Canonical encoding is the only complete write into the shared target. `.image` carries an immutable root image; `.overlay` carries only a separate writable-disk dependency. The Sandbox E payload is not published again as `.overlay`. Plaintext output uses `@digest`; codec-backed output uses `@hmac`. The target directory holds no complete staging copy for this tarstream path and creates no `<sid>.sandbox`, `<sid>.snapshot`, or other semantic alias.

A file target accepts a prepared view from the content provider. The provider measures a pinned DIFF once on demand when it lacks a payload commitment. Reusing that pin also reuses the commitment. A new pin may require another scan. Preparation errors stop publication.

Fresh finals have mode `0644`. The publisher uses `tarstream.PreparedWrite` to write the declared identity without hashing the payload again. It checks the planned encoded size against the bytes accepted after flushing and against the reopened file size. While the owned write fd is still open, `lstat` and `SameFile` confirm the canonical path still identifies the inode created by this invocation's `O_EXCL`. A metadata-only guard fd pins that inode across `Close`, which is called exactly once. The publisher then reopens with `O_RDONLY|O_NOFOLLOW` (also nonblocking so unexpected FIFOs cannot stall validation) and fully verifies regular-file type, role/payload name, logical size, canonical tarstream, marker, codec, crypto policy, digest scheme/digest, and the complete sequential stream. Path identity is checked again after validation. Existing finals undergo the same complete content validation; successful reuse does not change inode or bytes.

A write, flush or close error can arrive after every byte is readable, so it does not by itself authorize cleanup. The publisher still closes the writer and attempts reopened validation. If the final satisfies all publication requirements and the request remains active, full validation recovers a late write or close error as successful file publication. Cancellation, source changes, source read failures and unavailable verification expectations remain errors; a complete or uncertain final is retained. Cancellation does not start a separate long-running verification. This adds verification to error paths that previously stopped early; the normal success path keeps its existing verification work. Acceptance of one file does not complete the whole dependency graph or waive the other requirements of the request.

When assembling a new Bundle entirely from exact Manifest selections, the provider uses the ordered keys to name it before reading Chunks. Each distinct reader must supply its selected objects. Layer references retain their positions. Each Manifest and each shared Chunk is copied and verified once per source reader in an encoding pass. A fresh destination needs one encoding. Reuse still requires a reference encoding for physical comparison. Generated and mixed inputs retain a preparation pass.

When the selected E in a Manifest Bundle already has a portable disk graph, publication uses its existing Manifest identity. Source selection keeps the current-Bundle, ordered-refs, then remote precedence. A remote Manifest reference is retained without fetching its payload. A selected named Bundle remains at its original location: selection may read its member index, but location publication does not verify or copy its payload merely to retain that binding. The location target verifies the selected Manifests that it actually copies, including recorded admission, physical keys, and crypto domain. It performs ordered exact-byte copying of same-directory dependency Bundles and publishes the root `<key>.bundle` last. Each shared final is written once, reopened, validated as a canonical Bundle/root, and compared byte-for-byte with its source; the copied selection is strictly reverified through the target fd. Uploading a selected Bundle to a Manifest store still reads and verifies the physical objects it transfers. This creates no `.snapshot`/`.sandbox` substitute and does not rewrite the Bundle's `snapshot.cfg`.

When the selected E still contains a local disk Checkpoint, publication reads its pinned DIFF versions and generates portable disk payloads using `--mode`: role-specific tarstreams or Manifest Bundles for directory output, native Manifests/Chunks for Store. A selected S keeps its actual memory carrier while its `sandbox_ref` changes to the published E. Existing located bases retain their selectors. Required writes and reopened validation must complete before publication returns the root references.

The final path is briefly visible before writing finishes. Normal consumers must use only a root ref returned successfully by the publisher, which continues to publish dependencies first and root last. A concurrent publisher encountering a partial final reopens and validates it with bounded, context-aware exponential backoff. If the writer completes within that window, the final is reused. A still-incomplete or invalid final after bounded retries fails closed with an explicit cleanup/repair requirement; the publisher does not delete another owner's path. Symlinks, directories, FIFOs, and other nonregular finals are also rejected and preserved. Cleanup requires independent confirmation that the final is incomplete, successful `O_EXCL` creation by this publisher, and a path that still identifies the recorded inode. Ownership alone is insufficient: another publisher may already have accepted a complete final. Abandoned finals of unknown ownership need explicit cleanup or an owning retention/GC policy.

<a id="single-root-bundle"></a>

### Single-root image/Sandbox/Snapshot Manifest Bundle

`NewSingleRootBundlePublisher` is a typed named-location sink for an already assembled `RoleImage`, `RoleSandbox` or `RoleSnapshot` `sparse.Source`:

```text
logical source
  -> Manifest ingest with fixed write admission/customer key
  -> deterministic identity pass to a streaming hash sink
  -> replay the fixed source with the same key, admission and encoding options
  -> exclusive-create content-addressed <root>.bundle
  -> reopen/strict validate
  -> file://<root>.bundle@manifest:<root>@location:<name>
```

Assembled E/S sources may contain already-published named references. `NewSingleRootBundlePublisher` preserves those references without input location maps or parent-file reads and writes only the new Bundle to the requested output location. For `RoleSnapshot`, `PublishSource` also requires the known portable `sandbox_ref`, as shown in the [publication result report](#publication-report).

The source supports repeated reads. The first pass retains the root Manifest key, a physical Bundle digest and format metadata while discarding encoded Chunk bytes. The second pass writes the final `<root>.bundle` directly and checks the generated root against the planned identity. The customer key is resolved once for the publication; both passes use the same admission and encoding settings.

The only created file is the final Bundle, containing this logical root's Manifest and Chunks. Publication uses bounded Chunk buffers and preserves payload sparsity. The typed call site supplies the logical role; image, Sandbox and Snapshot readers retain their schema checks. Reuse requires matching admission, root, authenticated content and complete physical identity. Concurrent writers converge through bounded waiting, exclusive creation and full verification. The same completion and cleanup rules apply: a late write or close error can recover through full validation, while cancellation, a changed or unreadable source, or missing expected physical identity preserves an uncertain final and returns an error. Cleanup is limited to a final independently confirmed to be incomplete and still owned by this publisher. A replaced pathname retains the replacement inode and returns an ownership error.

Tarstream and Bundle are physical carriers, not logical roles. Tarstream contains a single role-specific payload and sparse envelope, with `@digest`/`@hmac` identity. Bundle contains Manifest/chunk records, write admission, and optional local encryption, with `@manifest` root identity. Single-root Bundle publication must not first build a tarstream; conversely, a Bundle root cannot be inferred just from an `.image`/`.sandbox` extension.

Named locations therefore require directory creation, exclusive file creation, writes/reads, stat/fstat/lstat, permission setting, seek/pread, close, and removal of incomplete files owned by this process. They do not rely on rename/renameat2, symlinks, hardlinks, reflinks, preservation of filesystem holes, advisory locks, or lock files, and perform no explicit file/directory sync. Successful file publication requires final-path reopening/full verification after closing the exclusive writer, path-identity checks, and satisfaction of the request and source requirements described above. The filesystem or underlying storage defines physical writeback.

Active encrypted `.overlay.diff` files remain in KDXTS format. Export reads only the decrypted Disk SnapshotView and creates a new immutable logical artifact. It never appends ZIP data to an active diff.

<a id="manifest-upload"></a>

## Manifest upload

An already assembled image or top-level Sandbox E can be ingested directly with `NewManifestPublisher(...).PublishSource(ctx, RoleImage|RoleSandbox, source)`. The caller retains source ownership. This path creates no local tarstream: chunks and deduplicated objects are written first, the root Manifest last, returning `manifest://<root>`.

Local tarstream graphs are ingested bottom-up:

```text
data/lower -> E -> S
```

Already portable Manifest/located dependencies retain their refs rather than being materialized and rewritten. Bundle roots use the exact-upload fast path: force verification of the selected Manifest closure, recorded admission, and physical objects; upload Chunk/Manifest objects unchanged; commit the root Manifest last. The root key and `snapshot.cfg` remain unchanged. Existing located selectors inside a Bundle therefore still require consumers to configure the corresponding ref-location; they are not silently rewritten into Manifest refs. Customer key, chunk/Manifest crypto, content verification, and store-generation admission follow Manifest configuration. E is the export root; S is the snapshot root.

<a id="manifest-bundle"></a>

## Manifest Bundle

Before pause, a Bundle completes:

- Write admission.
- Retention of portable dependencies and rewriting of located Bundle selectors.
- The plan to materialize unlocated local dependencies.
- The dependency set for the current operation.
- Exact Manifest copying from an unlocated parent Bundle or remote fallback; located parents retain canonical selectors.
- Ingestion of local tarstream dependencies.
- All ref replacements.

The writer then emits the metadata prefix once, writes Manifest/Chunk data, and finalizes with E's or S's root key. `FullVerify` uses the complete expected Manifest set. V1 does not infer E/S from outer ZIP magic.

<a id="publication-graph"></a>

## Publish graph

Publishing local tarstream E:

```text
parse E -> enumerate E explicit disk refs bottom-up
        -> publish node-local payload dependencies -> rewrite those refs
        -> rebuild E -> publish E last
```

`self` is never rewritten. A parent `.sandbox` used as a writable-disk layer is published as an `.overlay` payload. Used as the root-image carrier in a two-disk layout, its EROFS payload and image configuration are extracted and published as `.image`. Neither case recursively traverses the parent's configuration graph.

Publishing local tarstream S:

```text
publish memory from_refs as opaque memory layers
publish node-local S.sandbox_ref E graph
rewrite node-local sandbox_ref
rebuild S -> publish S last
```

The current S defines the ordered memory list and selects the current E disk graph. A memory parent contributes its memory payload. Ordinary publication can retain portable dependencies and use the exact Bundle-copy/upload path. A requested reference rewrite constructs new logical S/E artifacts through the selected target; Bundle-scoped dependencies acquire valid output bindings.

<a id="atomicity"></a>

## Atomicity and determinism

Portable YAML and E/S ZIP use canonical order, fixed metadata, and bounded bytes. Local `FileSink`/`BundleSink` retain same-directory temporaries, complete writes/checked `Close()`, and atomic no-replace rename; final commit is O(1). The alias updates only after root commit. Artifact capture/publication defines logical completion, not stable-storage durability. Neither local artifact path explicitly fsyncs files/directories; the filesystem/storage implementation governs physical writeback. Named ref-locations use a separate exclusive-create, checked-write/copy-once, reopen-and-full-verify protocol. Tarstream carriers directly supply identity; Bundle copying preserves exact bytes. Neither uses the local sink's capture/commit path.

Multidisk ordering is fixed: data disks first, root E last. Snapshot then writes memory S last. This makes the S/E root an auditable graph commit point.

<a id="streaming"></a>

## Streaming and memory use

- Sparse tarstream does not spool the logical stream to disk.
- Manifest ingest reads resident extents rather than materializing holes.
- Large E/S payloads are not staged in the per-run `/run` directory; CH's bounded config/state staging files go there. Caller-selected output directories remain separate and consume their selected filesystem's capacity. Named-location Bundle publication computes identity in a streaming pass and writes only its final content-addressed file.
- Bundle dependency planning performs remote I/O and admission before pause.
- V1 `--resume` may keep the VM paused until sink writes finish, preserving SnapshotView stability.

<a id="compatibility"></a>

## Artifact compatibility boundaries

The current provenance schema replaces the old snapshot provenance. An old `SnapshotConfig` containing resource/runtime/root/data/launch fields returns an explicit unsupported-format error. There is no old-format alias, dual reader, migration shim, feature flag, or zero-memory compatibility path. The `upload-snapshot` CLI alias in [Subcommands](runtime.md#operations) does not provide format compatibility.

E2B mapping occurs only in orchestrator:

```text
E2B memory=false
  -> sandbox-ctl export
  -> Sandbox resume source
  -> explicit sandbox-ctl run --from

E2B memory=true
  -> sandbox-ctl snapshot
  -> Snapshot resume source
  -> sandbox-ctl run --restore
```

S/E suffix geometry, deterministic ZIP encoding and sparse prefix/append views are implemented by `accelerator/pkg/tailzip`. Sandboxer supplies ordered role entries and size limits; the Sandbox/Snapshot modules retain their portable config, JSON/state and device-topology validation. Logical reference locations use `manifest.RefLocations`.

<a id="physical-retirement"></a>

## Deferred physical retirement of a frozen runtime

Logical runtime retirement and physical cleanup remain separate. After the
irreversible checkpoint commit, the Runtime fences old execution, joins backends,
releases ordinary disk and RunDir ownership, and seals usage. Reset TAP closes
the paused CH's TAP/TAPFD references without guest hot-unplug or device resume,
then sandbox-ctl sends SIGKILL. Only successful fencing, exact VMM identity and
the negotiated host/controller capability permit RuntimeRetired before full CH
exit. Existing TAPFD OPEN retries explicit TUNSETIFF EBUSY within its original
overall timeout.

The independent Holder already owns the committed frozen content and, when
managed, its transferred memory quota. The original Runtime's cleanup worker
joins the sole CH reaper and releases private mappings independently of Holder
localization. Delayed CH exit delays R0's resource end and H0's final quota release,
not logical retirement or a newly admitted R1. The content record's
ExecutionRetired flag is the logical boundary, never physical release proof.

Resource inventory checks exact boot ID, PID/start time and owned cgroup identity.
H0 can end content work first, but its fixed charge is released only after both
H0 and source R0 have ended. H0 death before R0 cleanup preserves that charge.
Retired CH cleanup never rewrites the shared usage path; the unobserved native
CPU tail is unknown. Portable S/E, Bundle and tarstream formats are unchanged.
Deploy matching components after draining old active responsibilities; old
completed artifacts are adapted only at the ordinary read boundary.

<a id="related"></a>

## Related documentation

[Runtime: start, control, capture and restore](runtime.md) | [Sandbox configuration reference](configuration.md) | [Guest memory and lazy restore](memory.md) | [Block storage: devices, writable state and checkpoints](block-storage.md) | [Resource control and usage accounting](resources.md) | [Guest ABI: boot, applications and host protocols](guest-abi.md) | [VMM integration and Cloud Hypervisor patches](vmm.md)

[Component entry](../README.md) · [Native builds and patch materials](../native-deps/README.md)

### Managed Live publication

`PlanCheckpointLive` derives short `live://` object references from the source sandbox, retained checkpoint and immutable artifact recipe. A snapshot carries its captured runtime. Use `LivePlan.Checkpoint` to persist the whole plan and project its sandbox and disks. Reopen the same frozen E for a disk or cold start. Compare the actual inventory before granting access. Drain earlier Live publications before upgrading publishers.

The dedicated launcher supplies an already connected stream on FD 3 and a local Unix control stream on FD 4. `publish --live=fd:3 --live-gate-fd=4` accepts one PREPARE, emits READY with the selected report, then waits for a complete GO. The launcher may consume the PREPARE type byte together with the descriptor and set `KUASAR_LIVE_PREPARE_TYPE=1`. Aborting or closing the control stream before GO prevents data transfer. The original standalone FD mode is unchanged.

`LiveCheckpointStatus` checks the specified bindings locally. A usable writer can satisfy reads while localization is still false. `ctl.ReconcileLiveDisk` checks the original run and bind intent without sending replacement descriptors. Pending requests remain pending. A negative result fences the attempt against late delivery.

For a deferred slot bind, the initial configuration can contain only an empty slot.
Use `run --live-prestarted` with `--enable-checkpoint` and the same `--sandbox-id`
as the receiver. This keeps the existing receiver available until the runtime
binds the selected disk. It cannot be combined with `--live-from`.

#### Reading a Live disk before localization

When both peers support range layouts, opening E, overlay and image objects waits for authentication, scope and metadata validation. Reading the ZIP directory at the end of E only queries the requested bytes. A cache miss for a layout lookup costs a round trip. A direct read of a contiguous Data extent can obtain the bytes in that same exchange. Hole exposes the parent layer and explicit Zero masks it. Missing ranges stay unknown until verified.

The existing HTTP/2 artifact stream negotiates `Kuasar-Live-Layout: ranges-v1` in both directions. REGISTER and META are unchanged. GET_RUNS (11) uses the READ request ID, byte offset, length and priority. Its RUNS reply names the same request and covers a nonempty contiguous prefix. Foreground byte reads may append byte 1 to request a DATA reply for a wholly Data extent. Background capture pipelines up to eight 128 MiB windows, each capped at 1024 runs, and adapts to short replies. Layout and payload operations share the same limits, priorities, cancellation and authenticated connection.

Foreground demand for a shared READ or GET_RUNS can arrive while the operation is waiting to reopen a stream. Once sent, the request is promoted by ID on negotiated peers, including upstream hops. Legacy peers keep the ID-zero promotion for the full layout. Independent foreground reads can proceed through a cascading Live publisher during a background lookup. Both the Live registration and the receiving Holder reserve the last slot for foreground work. The Holder propagates priority, promotion and cancellation across the local socket. The slot remains charged until its terminal response arrives. A byte probe can end inside a page. Publication resolves that unknown edge before encoding sparse coverage. Capped lookups and full-layout replies keep artificial window boundaries page-aligned. Reopening through an older publisher also obtains its physical READ boundaries, even if the logical layout was fully cached.

Upgrade both publishers and receivers, including programs linked against the Holder client, for the shorter open path. Older peers retain the full layout exchange. S and memory keep their original validation. A negotiated protocol violation fails the operation. Reconnecting revalidates scope and metadata and retains verified intervals. Only full coverage permits `haveLayout`. Local completion still requires a verified save and handoff. Reads already in flight drain before upstream release.
