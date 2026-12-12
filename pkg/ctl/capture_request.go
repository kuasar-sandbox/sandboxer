package ctl

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

// ValidateCaptureRequest checks the operation boundary before admission,
// directory creation, backend access or guest quiesce.
func ValidateCaptureRequest(r Request) error {
	r = NormalizeCaptureRequest(r)
	checkpoint := r.Type == TypeCheckpointSnapshotRequest || r.Type == TypeCheckpointExportRequest
	memory := r.Type == TypeSnapshotRequest || r.Type == TypeCheckpointSnapshotRequest
	if checkpoint && r.MergeRef != nil && !*r.MergeRef {
		r.MergeRef = nil
	}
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
		if r.Mode != "" {
			return errors.New("checkpoint create does not accept mode; set checkpoint-mode when starting the instance")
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
	if !memory && (r.DropCaches != nil || r.MergeRef != nil || r.NoWaitForPreviousMemorySave) {
		return errors.New("non-memory capture does not accept drop-caches or merge-ref")
	}
	if r.HostRetirement != nil && (!checkpoint || r.ResumeAfter || r.DiskName != "") {
		return errors.New("host retirement requires a whole terminal checkpoint")
	}
	_, err := r.SnapshotMode()
	return err
}

// UnmarshalJSON also rejects removed/irrelevant fields when explicitly false or
// empty. Presence at a wire boundary is different from a Go zero value.
func (r *Request) UnmarshalJSON(raw []byte) error {
	type wire Request
	var decoded wire
	var header struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return err
	}
	checkpoint := header.Type == TypeCheckpointSnapshotRequest || header.Type == TypeCheckpointExportRequest
	memory := header.Type == TypeSnapshotRequest || header.Type == TypeCheckpointSnapshotRequest
	capture := checkpoint || header.Type == TypeSnapshotRequest || header.Type == TypeExportRequest
	if !capture {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			return err
		}
		*r = Request(decoded)
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	// encoding/json matches struct tags case-insensitively. Apply the same
	// match to explicit empty or false options before accepting the request.
	present := func(tag string) bool {
		if checkpoint && tag == "merge_ref" && decoded.MergeRef != nil && !*decoded.MergeRef {
			return false
		}
		for key := range fields {
			if strings.EqualFold(key, tag) {
				return true
			}
		}
		return false
	}
	if present("disk_name") && decoded.DiskName == "" {
		return errors.New("capture disk name cannot be empty")
	}
	reject := func(names ...string) error {
		for _, name := range names {
			if present(name) {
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
		if err := reject("drop_caches", "merge_ref", "no_wait_for_previous_memory_save"); err != nil {
			return err
		}
	}
	if memory {
		if err := reject("disk_name"); err != nil {
			return err
		}
	}
	if checkpoint && (decoded.Mode != "" || !memory && present("mode")) {
		return errors.New("checkpoint create does not accept mode; set checkpoint-mode when starting the instance")
	}
	if checkpoint && (memory || decoded.MergeRef != nil && !*decoded.MergeRef) {
		decoded.MergeRef = nil
	}
	*r = Request(decoded)
	return nil
}

// NormalizeCaptureRequest applies compatibility flags before presence/conflict or history planning.
func NormalizeCaptureRequest(r Request) Request {
	checkpoint := r.Type == TypeCheckpointSnapshotRequest || r.Type == TypeCheckpointExportRequest
	if checkpoint && (r.Type == TypeCheckpointSnapshotRequest || r.MergeRef != nil && !*r.MergeRef) {
		r.MergeRef = nil
	}
	return r
}
