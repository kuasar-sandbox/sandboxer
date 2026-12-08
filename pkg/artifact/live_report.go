package artifact

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

// LivePublishReport is the explicit Live target contract. Ordinary publishers
// and capture reports keep their existing encodings. Do not add MarshalJSON:
// callers embed reports alongside their own result fields.
type LivePublishReport struct {
	PublishReport
	Live     bool     `json:"live"`
	LiveRefs []string `json:"liveRefs,omitempty"`
}

type LiveDiskReport struct {
	DiskReport
	Live     bool     `json:"live"`
	LiveRefs []string `json:"liveRefs,omitempty"`
}

// NewLivePublishReport checks the public projection against the actual frozen
// service inventory. An unexpanded private inventory cannot supply omitted
// members of the public graph.
func NewLivePublishReport(report PublishReport, inventory []string, role LogicalRole) (LivePublishReport, error) {
	var err error
	report.RemovedRefs, err = liveRemovedRefs(report.RemovedRefs)
	if err != nil {
		return LivePublishReport{}, err
	}
	out := LivePublishReport{PublishReport: report, Live: len(inventory) > 0}
	if out.Live {
		out.LiveRefs = slices.Clone(inventory)
	}
	if err := out.Validate(role); err != nil {
		return LivePublishReport{}, err
	}
	return out, nil
}

func NewLiveDiskReport(report DiskReport, inventory []string) (LiveDiskReport, error) {
	var err error
	report.RemovedRefs, err = liveRemovedRefs(report.RemovedRefs)
	if err != nil {
		return LiveDiskReport{}, err
	}
	out := LiveDiskReport{DiskReport: report, Live: len(inventory) > 0}
	if out.Live {
		out.LiveRefs = slices.Clone(inventory)
	}
	if err := out.Validate(); err != nil {
		return LiveDiskReport{}, err
	}
	return out, nil
}

func (r LivePublishReport) Validate(role LogicalRole) error {
	if err := r.PublishReport.Validate(role); err != nil {
		return err
	}
	if err := validateLiveRemoved(r.RemovedRefs); err != nil {
		return err
	}
	roots := []string{r.SandboxRef}
	if r.SnapshotRef != "" {
		roots = append(roots, r.SnapshotRef)
	}
	return validateLiveReport(r.Refs, r.Live, r.LiveRefs, roots, r.SandboxRefs, r.SnapshotRefs)
}

func (r LiveDiskReport) Validate() error {
	if err := r.DiskReport.Validate(); err != nil {
		return err
	}
	if err := validateLiveRemoved(r.RemovedRefs); err != nil {
		return err
	}
	return validateLiveReport(r.Refs, r.Live, r.LiveRefs, nil, r.DiskRefs)
}

func liveRemovedRefs(refs []string) ([]string, error) {
	if refs == nil {
		return nil, nil
	}
	result := make([]string, 0, len(refs))
	for _, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, err
		}
		ref.Source = ""
		result = append(result, ref.String())
	}
	sort.Strings(result)
	return slices.Compact(result), nil
}
func validateLiveRemoved(refs []string) error {
	for _, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return err
		}
		if ref.Source != "" {
			return errors.New("Live report removedRefs contains a receiver source alias")
		}
	}
	return nil
}

func liveInventory(groups ...[]string) ([]string, error) {
	seen := map[string]bool{}
	constraints := map[string]string{}
	for _, group := range groups {
		for _, raw := range group {
			r, err := manifest.ParseRef(raw)
			if err != nil {
				return nil, err
			}
			if r.Source != "" {
				return nil, errors.New("live report: receiver source aliases cannot be published")
			}
			if r.Scheme != manifest.RefSchemeLive {
				continue
			}
			constraint := ""
			if r.Digest != "" {
				constraint = r.DigestScheme + ":" + r.Digest
			}
			if previous := constraints[r.Path]; previous != "" && constraint != "" && previous != constraint {
				return nil, errors.New("live report: conflicting constraints for the same locator")
			}
			if constraint != "" {
				constraints[r.Path] = constraint
			}
			seen[r.Service().String()] = true
		}
	}
	out := make([]string, 0, len(seen))
	for ref := range seen {
		out = append(out, ref)
	}
	sort.Strings(out)
	return out, nil
}

func validateLiveReport(refs, live bool, inventory []string, roots []string, groups ...[]string) error {
	all := append([][]string{roots}, groups...)
	expected, err := liveInventory(all...)
	if err != nil {
		return err
	}
	if !live {
		if inventory != nil || len(expected) != 0 {
			return errors.New("live report: live:false must omit liveRefs and contain no live references")
		}
		return nil
	}
	if !refs || len(inventory) == 0 {
		return errors.New("live report: live:true requires refs:true and nonempty liveRefs")
	}
	if !slices.Equal(inventory, expected) {
		return errors.New("live report: liveRefs must exactly match the sorted unique service projection")
	}
	return nil
}

func decodeLiveFields(data []byte) ([]byte, bool, []string, error) {
	fields, err := decodeReportFields(data)
	if err != nil {
		return nil, false, nil, err
	}
	var live bool
	value, present := fields["live"]
	if !present || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
		return nil, false, nil, errors.New("live report: live must be an explicit boolean")
	}
	if err := json.Unmarshal(value, &live); err != nil {
		return nil, false, nil, err
	}
	delete(fields, "live")
	if _, ok := fields["refs"]; !ok {
		return nil, false, nil, errors.New("live report: refs must be explicit")
	}
	var inventory []string
	value, present = fields["liveRefs"]
	if live {
		if !present || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return nil, false, nil, errors.New("live report: missing liveRefs")
		}
		if err := json.Unmarshal(value, &inventory); err != nil {
			return nil, false, nil, err
		}
		if len(inventory) == 0 {
			return nil, false, nil, errors.New("live report: empty liveRefs")
		}
	} else if present {
		return nil, false, nil, errors.New("live report: live:false must omit liveRefs")
	}
	delete(fields, "liveRefs")
	ordinary, err := json.Marshal(fields)
	return ordinary, live, inventory, err
}

func DecodeLivePublishReport(data []byte, role LogicalRole) (LivePublishReport, error) {
	ordinary, live, inventory, err := decodeLiveFields(data)
	if err != nil {
		return LivePublishReport{}, err
	}
	report, err := DecodePublishReport(ordinary, role)
	if err != nil {
		return LivePublishReport{}, err
	}
	out := LivePublishReport{PublishReport: report, Live: live, LiveRefs: inventory}
	if err := out.Validate(role); err != nil {
		return LivePublishReport{}, fmt.Errorf("live publication: %w", err)
	}
	return out, nil
}

func DecodeLiveDiskReport(data []byte) (LiveDiskReport, error) {
	ordinary, live, inventory, err := decodeLiveFields(data)
	if err != nil {
		return LiveDiskReport{}, err
	}
	report, err := DecodeDiskReport(ordinary)
	if err != nil {
		return LiveDiskReport{}, err
	}
	out := LiveDiskReport{DiskReport: report, Live: live, LiveRefs: inventory}
	if err := out.Validate(); err != nil {
		return LiveDiskReport{}, fmt.Errorf("live disk publication: %w", err)
	}
	return out, nil
}
