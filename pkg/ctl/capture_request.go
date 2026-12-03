package ctl

import (
	"bytes"
	"encoding/json"
	"errors"
)

// ValidateCaptureRequest checks the operation boundary before admission,
// directory creation, backend access or guest quiesce.
func ValidateCaptureRequest(r Request) error {
	checkpoint := r.Type == TypeCheckpointSnapshotRequest || r.Type == TypeCheckpointExportRequest
	memory := r.Type == TypeSnapshotRequest || r.Type == TypeCheckpointSnapshotRequest
	if r.Type == TypeExportReportRequest {
		return errors.New("capture does not upload; publish the frozen result separately")
	}
	if checkpoint {
		if r.CheckpointID == "" {
			return errors.New("checkpoint create requires an ID")
		}
		if r.OutDir != "" {
			return errors.New("checkpoint create uses its owner directory; output is not accepted")
		}
		if memory && r.ResumeAfter {
			return errors.New("memory checkpoint does not support resume")
		}
		if r.DiskName != "" && r.Mode != "" {
			return errors.New("single-disk checkpoint does not accept a carrier mode")
		}
	} else {
		if r.CheckpointID != "" {
			return errors.New("ordinary capture cannot create a checkpoint")
		}
		if r.OutDir == "" {
			return errors.New("capture requires an output directory")
		}
		if r.HostRetirement != nil || r.NoWaitForPreviousMemorySave {
			return errors.New("checkpoint lifecycle options require checkpoint create")
		}
	}
	if memory && r.DiskName != "" {
		return errors.New("memory capture cannot select a single disk")
	}
	if !memory && (r.DropCaches != nil || r.MergeRef != nil || r.HostRetirement != nil || r.NoWaitForPreviousMemorySave) {
		return errors.New("non-memory capture does not accept drop-caches or merge-ref")
	}
	_, err := r.SnapshotMode()
	return err
}

// UnmarshalJSON also rejects removed/irrelevant fields when explicitly false or
// empty. Presence at a wire boundary is different from a Go zero value.
func (r *Request) UnmarshalJSON(raw []byte) error {
	type wire Request
	var decoded wire
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	checkpoint := decoded.Type == TypeCheckpointSnapshotRequest || decoded.Type == TypeCheckpointExportRequest
	memory := decoded.Type == TypeSnapshotRequest || decoded.Type == TypeCheckpointSnapshotRequest
	capture := checkpoint || decoded.Type == TypeSnapshotRequest || decoded.Type == TypeExportRequest
	if capture {
		reject := func(names ...string) error {
			for _, name := range names {
				if _, ok := fields[name]; ok {
					return errors.New("capture does not accept " + name)
				}
			}
			return nil
		}
		if !checkpoint {
			if err := reject("checkpoint_id", "host_retirement", "no_wait_for_previous_memory_save"); err != nil {
				return err
			}
		}
		if checkpoint {
			if err := reject("out_dir"); err != nil {
				return err
			}
		}
		if !memory {
			if err := reject("drop_caches", "merge_ref", "no_wait_for_previous_memory_save", "host_retirement"); err != nil {
				return err
			}
		}
		if memory {
			if err := reject("disk_name"); err != nil {
				return err
			}
		}
		if checkpoint && decoded.DiskName != "" {
			if err := reject("mode"); err != nil {
				return err
			}
		}
	}
	*r = Request(decoded)
	return nil
}
