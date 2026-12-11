// Package ctl is the host-local control protocol spoken on
// <run-root>/<path-id>/ctl.sock between the short-lived sandbox-ctl
// subcommands (snapshot / exec) and the long-running sandbox-ctl run
// process that owns the VMM.
//
// Wire format: [4 bytes LE length][JSON] — identical framing to the
// vsock management protocol (pkg/proto), kept separate because
// ctl.sock is a host-local UDS carrying host-side request types, not a
// guest channel.
//
// Request shapes:
//
//   - snapshot_request — one request, one response, conn closes. The
//     run process handles it via Server.SnapshotHandler.
//   - export_request — one request, one response, conn closes. It captures
//     disk state only and never aliases snapshot_request.
//   - exec_request — handshake (exec_request → exec_ack|error), then
//     the SAME connection switches to the stdio MUX (pkg/mux)
//     end-to-end between `sandbox-ctl exec` and the guest. The run
//     process pipes bytes through transparently after the ack.
//   - shutdown_request — exact-run normal stop, shutdown_accepted fixes the
//     owner deadline, then shutdown_done follows actual retirement.
//   - usage_request — read existing live/saved/history state, one response;
//     never triggers observations or persistence.
//   - resource_stats_request — read the effective resource specification and
//     live host VMM cgroup counters, without guest or controller operations.
package ctl

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"

	"github.com/kuasar-sandbox/sandboxer/internal/wireio"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

// Request is a control request on ctl.sock. Type selects which fields
// are populated.
type Request struct {
	Shutdown                    *ShutdownRequest      `json:"shutdown,omitempty"`
	HostRetirement              *HostRetirementPermit `json:"host_retirement,omitempty"`
	NoWaitForPreviousMemorySave bool                  `json:"no_wait_for_previous_memory_save,omitempty"`
	CaptureStateQuery           *CaptureStateQuery    `json:"capture_state_query,omitempty"`
	BodyBytes                   int                   `json:"body_bytes,omitempty"`
	FDCount                     int                   `json:"fd_count,omitempty"`
	UsageHistory                bool                  `json:"usage_history,omitempty"`
	UsageCursor                 int64                 `json:"usage_cursor,omitempty,string"`
	UsageLimit                  int                   `json:"usage_limit,omitempty"`
	Type                        string                `json:"type"`
	CheckpointID                string                `json:"checkpoint_id,omitempty"`
	DiskName                    string                `json:"disk_name,omitempty"`
	CheckpointOwner             string                `json:"checkpoint_owner,omitempty"`
	CheckpointSources           *CheckpointSources    `json:"checkpoint_sources,omitempty"`
	CheckpointRefs              []DiffCheckpointRef   `json:"checkpoint_refs,omitempty"`

	// Ordinary captures require OutDir; ResumeAfter defaults to false
	// (zero value = sandbox is destroyed after snapshot).
	OutDir string `json:"out_dir,omitempty"`
	// Mode is optional for wire compatibility. Empty means local tarstream;
	// bundle selects one multi-Manifest ZIP Bundle.
	Mode        string `json:"mode,omitempty"`
	ResumeAfter bool   `json:"resume_after,omitempty"`
	StagingDir  string `json:"staging_dir,omitempty"`
	// nil means that guest caches are preserved; callers can explicitly opt in
	// to cache dropping with a true value.
	DropCaches *bool `json:"drop_caches,omitempty"`
	MergeRef   *bool `json:"merge_ref,omitempty"`

	// exec_request: the command + stdio the caller wants run inside the
	// already-running sandbox.
	Exec *proto.ExecSpec `json:"exec,omitempty"`
}

// Response is the run-process reply.
type Response struct {
	Shutdown                    *ShutdownTarget `json:"shutdown,omitempty"`
	ShutdownDeadlineMonotonicNS int64           `json:"shutdown_deadline_monotonic_ns,omitempty,string"`
	// BeforeWrite is used only by committed frozen-memory captures. The server
	// detaches this connection from Runtime shutdown before invoking it; SDK
	// callers first leave their operation wait group. It waits for retirement,
	// never for the detached memory write.
	BeforeWrite  func() error     `json:"-"`
	CaptureState *CaptureState    `json:"capture_state,omitempty"`
	DiskState    *DiskStateReport `json:"disk_state,omitempty"`
	// SandboxID identifies the usage owner even when live/saved/history is empty.
	SandboxID     string          `json:"sandbox_id,omitempty"`
	ResourceStats *ResourceStats  `json:"resource_stats,omitempty"`
	Usage         json.RawMessage `json:"usage,omitempty"`
	Type          string          `json:"type"`

	Code            string              `json:"code,omitempty"`
	Checkpoints     []DiffCheckpointRef `json:"checkpoints,omitempty"`
	CheckpointCount int                 `json:"checkpoint_count,omitempty"`

	// snapshot_done fields.
	MemorySize          uint64   `json:"memory_size,omitempty"`
	MemoryResident      uint64   `json:"memory_resident,omitempty"`
	WallclockFrozenMs   int64    `json:"wallclock_frozen_ms,omitempty"`
	WallclockPauseMs    int64    `json:"wallclock_pause_ms,omitempty"`
	WallclockDumpMs     int64    `json:"wallclock_dump_ms,omitempty"`
	SnapshotManifestKey string   `json:"snapshot_manifest_key,omitempty"`
	OverlayManifestKey  string   `json:"overlay_manifest_key,omitempty"`
	SnapshotRef         string   `json:"snapshot_ref,omitempty"`
	SnapshotPath        string   `json:"snapshot_path,omitempty"`
	OverlayPath         string   `json:"overlay_path,omitempty"`
	OverlayRef          string   `json:"overlay_ref,omitempty"`
	SandboxManifestKey  string   `json:"sandbox_manifest_key,omitempty"`
	SandboxPath         string   `json:"sandbox_path,omitempty"`
	SandboxRef          string   `json:"sandbox_ref,omitempty"`
	DiskRefs            []string `json:"disk_refs,omitempty"`
	DiskPaths           []string `json:"disk_paths,omitempty"`
	// DiskPath locates a bounded local DiskV1 result, keeping large graphs out
	// of the control frame. DiskCheckpointPath is a managed source descriptor.
	// CheckpointID identifies a successfully created managed capture (E/S or Disk).
	CheckpointID       string                 `json:"checkpoint_id,omitempty"`
	DiskPath           string                 `json:"disk_path,omitempty"`
	DiskCheckpointPath string                 `json:"disk_checkpoint_path,omitempty"`
	DropCachesResult   proto.DropCachesResult `json:"drop_caches_result,omitempty"`
	// ExportReferences is present only for an export_report_request. DiskRefs
	// above remains the newly captured data disks, not the complete E graph.
	ExportReferences *ExportReferences `json:"export_references,omitempty"`

	// exec_ack: the stdio channel set the guest actually established
	// (the caller bridges exactly these MUX streams).
	Stdio *proto.StdioSpec `json:"stdio,omitempty"`

	// type=error: human-readable reason.
	Msg string `json:"msg,omitempty"`

	// AfterWrite is an in-process lifecycle continuation. It is never encoded
	// on ctl.sock. The response owner must invoke it after the framed write
	// completes or fails, including a disconnected peer. Server does this; direct
	// handler callers inherit the same obligation. It must not run before writing.
	AfterWrite func() `json:"-"`
}

// DropCachesEnabled reports the per-snapshot cache policy. A missing field
// means false so snapshots preserve guest caches by default.
func (r Request) DropCachesEnabled() bool {
	return r.DropCaches != nil && *r.DropCaches
}

// MergeRefEnabled reports whether a local parent memory ref is flattened into
// the new self artifact. A missing field means true for wire compatibility.
func (r Request) MergeRefEnabled() bool {
	if r.Type == TypeCheckpointSnapshotRequest {
		return true
	}
	return r.MergeRef == nil || *r.MergeRef
}

const (
	SnapshotModeLocal  = "local"
	SnapshotModeBundle = "bundle"
)

// SnapshotMode returns the backward-compatible mode or rejects unknown input.
func (r Request) SnapshotMode() (string, error) {
	switch r.Mode {
	case "", SnapshotModeLocal:
		return SnapshotModeLocal, nil
	case SnapshotModeBundle:
		return SnapshotModeBundle, nil
	default:
		return "", fmt.Errorf("snapshot mode %q invalid (want local|bundle)", r.Mode)
	}
}

const (
	TypeSnapshotRequest       = "snapshot_request"
	TypeSnapshotDone          = "snapshot_done"
	TypeExportRequest         = "export_request"
	TypeExportReportRequest   = "export_report_request"
	TypeExportDone            = "export_done"
	TypeExecRequest           = "exec_request"
	TypeExecAck               = "exec_ack"
	TypeError                 = "error"
	TypeUsageRequest          = "usage_request"
	TypeUsageResponse         = "usage_response"
	TypeResourceStatsRequest  = "resource_stats_request"
	TypeResourceStatsResponse = "resource_stats_response"
	TypeShutdownRequest       = "shutdown_request"
	TypeShutdownAccepted      = "shutdown_accepted"
	TypeShutdownDone          = "shutdown_done"
)

// MaxMessageBytes caps any single message on ctl.sock.
const MaxMessageBytes = 64 * 1024

// WriteMessage writes v as length-prefixed JSON.
func WriteMessage(w io.Writer, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(body) > MaxMessageBytes {
		return fmt.Errorf("ctl: message too large: %d > %d", len(body), MaxMessageBytes)
	}
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(body)))
	if err := wireio.WriteAll(w, lenBuf[:]); err != nil {
		return err
	}
	return wireio.WriteAll(w, body)
}

// ReadMessage reads length-prefixed JSON into v (a pointer).
func ReadMessage(r io.Reader, v any) error {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return err
	}
	n := binary.LittleEndian.Uint32(lenBuf[:])
	if n > MaxMessageBytes {
		return fmt.Errorf("ctl: oversized message: %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return err
	}
	return json.Unmarshal(body, v)
}
