package resource

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// FeatureClientInstances identifies the CID accounting protocol. A managed
// capture must negotiate this feature before freezing its source.
const FeatureClientInstances = "client_instances_v1"

const (
	RoleRuntime     = "runtime"
	RoleHolder      = "holder"
	PhaseActive     = "active"
	PhasePending    = "pending"
	PhaseRetiring   = "retiring"
	PhaseEnded      = "ended"
	PhaseReleased   = "released"
	TypeRegister    = "register"
	TypeSplitMemory = "split_memory"
)

// NewClientID identifies one process instance, never a business sandbox or an
// immutable content object. Reconnection preserves this ID.
func NewClientID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func ValidClientID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 16 && hex.EncodeToString(b) == id
}

// InstanceLeasePath cannot alias another generation of the same sandbox.
func InstanceLeasePath(controllerSocket, cid string) string {
	return filepath.Join(LeaseDir(controllerSocket), "client-"+cid+".json")
}

func (l Lease) Path() string {
	if l.Version == InstanceLeaseVersion {
		return InstanceLeasePath(l.ControllerSocket, l.ClientID)
	}
	return LeasePath(l.ControllerSocket, l.SandboxID)
}

// ProcessIdentity survives PID reuse and host reboot. It is read from the
// host process view, not from a caller's claimed PID alone.
type ProcessIdentity struct {
	BootID    string `json:"boot_id"`
	PID       int    `json:"pid"`
	StartTime uint64 `json:"start_time"`
}

func (p ProcessIdentity) Validate() error {
	if p.PID <= 0 || p.StartTime == 0 || len(p.BootID) != 36 {
		return errors.New("resource: invalid process identity")
	}
	return nil
}

func IdentifyProcess(pid int) (ProcessIdentity, error) {
	if pid <= 0 {
		return ProcessIdentity{}, errors.New("resource: invalid PID")
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ProcessIdentity{}, err
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ProcessIdentity{}, err
	}
	// comm may contain spaces and parentheses; fields after its last ')' start
	// at stat field 3. starttime is field 22.
	end := strings.LastIndexByte(string(raw), ')')
	if end < 0 {
		return ProcessIdentity{}, errors.New("resource: malformed process stat")
	}
	fields := strings.Fields(string(raw[end+1:]))
	if len(fields) < 20 || fields[0] == "Z" || fields[0] == "X" {
		return ProcessIdentity{}, os.ErrNotExist
	}
	start, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return ProcessIdentity{}, err
	}
	p := ProcessIdentity{BootID: strings.TrimSpace(string(boot)), PID: pid, StartTime: start}
	return p, p.Validate()
}

// Alive only proves absence on a missing or different process. Inspection
// errors must retain the account until recovery can establish an exit proof.
func (p ProcessIdentity) Alive() (bool, error) {
	if err := p.Validate(); err != nil {
		return false, err
	}
	actual, err := IdentifyProcess(p.PID)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	return actual == p, nil
}

// ClientAccount is a resource fact, independent of checkpoint storage. Holder
// accounts have a fixed memory balance and may remain ended but unsettled while
// their source runtime still owns an old mapping or VMM.
type ClientAccount struct {
	ClientID       string          `json:"client_id"`
	SandboxID      string          `json:"sandbox_id"`
	Role           string          `json:"role"`
	Phase          string          `json:"phase"`
	Pool           string          `json:"pool"`
	Memory         uint64          `json:"memory_quota"`
	Cache          uint64          `json:"cache_quota,omitempty"`
	Revision       uint64          `json:"revision"`
	Process        ProcessIdentity `json:"process"`
	LeasePath      string          `json:"lease_path"`
	CgroupPath     string          `json:"cgroup_path,omitempty"`
	CleanupScope   string          `json:"cleanup_scope,omitempty"`
	SourceClientID string          `json:"source_client_id,omitempty"`
	// SplitSource and SplitRevision preserve the exact replay result even after
	// source dependency clearance or holder release. They never carry authority.
	SplitSource   string `json:"split_source,omitempty"`
	SplitRevision uint64 `json:"split_revision,omitempty"`
}

func (a ClientAccount) Validate() error {
	if !ValidClientID(a.ClientID) || a.SandboxID == "" || a.Pool == "" || a.Revision == 0 {
		return errors.New("resource: invalid client account identity")
	}
	if err := a.Process.Validate(); err != nil {
		return err
	}
	if a.Role != RoleRuntime && a.Role != RoleHolder {
		return errors.New("resource: invalid client role")
	}
	switch a.Phase {
	case PhaseActive, PhasePending, PhaseRetiring, PhaseEnded, PhaseReleased:
	default:
		return errors.New("resource: invalid client phase")
	}
	if a.Role == RoleRuntime && (a.Phase == PhasePending || a.SourceClientID != "" || a.SplitSource != "") {
		return errors.New("resource: runtime has holder state")
	}
	if a.Role == RoleHolder && a.Phase == PhaseRetiring {
		return errors.New("resource: holder cannot retire as runtime")
	}
	if a.Role == RoleRuntime && a.Phase == PhaseRetiring && a.Memory != 0 {
		return errors.New("resource: retiring runtime must have zero transferred balance")
	}
	if a.Role == RoleHolder && a.Cache != 0 || a.Phase == PhaseReleased && a.Cache != 0 {
		return errors.New("resource: cache responsibility belongs only to an unreleased runtime")
	}
	if a.Role == RoleHolder {
		if a.Phase == PhasePending && (a.SourceClientID == "" || a.SplitSource != "") {
			return errors.New("resource: pending holder needs its source responsibility")
		}
		if (a.Phase == PhaseActive || a.Phase == PhaseEnded) && (a.SplitSource == "" || a.Memory == 0) {
			return errors.New("resource: active holder lacks committed fixed quota")
		}
		if a.SplitSource != "" && a.SourceClientID != "" && a.SourceClientID != a.SplitSource {
			return errors.New("resource: holder source differs from committed Split")
		}
	}
	if a.SourceClientID != "" && (!ValidClientID(a.SourceClientID) || a.SourceClientID == a.ClientID) {
		return errors.New("resource: invalid source dependency")
	}
	if (a.SplitSource == "") != (a.SplitRevision == 0) || a.SplitSource != "" && !ValidClientID(a.SplitSource) {
		return errors.New("resource: invalid split replay")
	}
	if a.Phase == PhaseReleased && (a.Memory != 0 || a.SourceClientID != "") || a.Phase == PhasePending && a.Memory != 0 {
		return errors.New("resource: invalid terminal or pending balance")
	}
	return nil
}

const FeatureDeferredVMMExit = "checkpoint_deferred_vmm_exit_v1"
