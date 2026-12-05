package ctl

import (
	"encoding/json"
	"testing"
)

func TestCaptureWireRejectsRemovedAndIrrelevantFieldsBeforeAdmission(t *testing.T) {
	for _, raw := range []string{
		`{"type":"snapshot_request","out_dir":"/unused","upload":false}`,
		`{"type":"snapshot_request","out_dir":"/unused","checkpoint_id":""}`,
		`{"type":"export_request","out_dir":"/unused","drop_caches":false}`,
		`{"type":"export_request","out_dir":"/unused","merge_ref":true}`,
		`{"type":"export_request","out_dir":"/unused","no_wait_for_previous_memory_save":false}`,
		`{"type":"snapshot_request","out_dir":"/unused","disk_name":""}`,
		`{"type":"checkpoint_export_request","checkpoint_id":"cp","mode":""}`,
		`{"type":"checkpoint_export_request","checkpoint_id":"cp","mode":"bundle"}`,

		`{"type":"export_request","out_dir":"/unused","disk_name":""}`,
		`{"type":"export_request","out_dir":"/unused","DISK_NAME":""}`,
		`{"type":"snapshot_request","out_dir":"/unused","CHECKPOINT_ID":""}`,
		`{"type":"export_request","out_dir":"/unused","DROP_CACHES":false}`,
	} {
		var req Request
		if err := json.Unmarshal([]byte(raw), &req); err == nil {
			t.Fatalf("accepted obsolete/irrelevant explicit option: %s", raw)
		}
	}
}
func TestCaptureOperationMatrix(t *testing.T) {
	valid := []Request{
		{Type: TypeSnapshotRequest, OutDir: "/output"},
		{Type: TypeExportRequest, OutDir: "/output", DiskName: "workspace", Mode: "bundle"},
		{Type: TypeCheckpointExportRequest, CheckpointID: "cp"},
		{Type: TypeCheckpointExportRequest, CheckpointID: "cp", DiskName: "workspace", ResumeAfter: true},
		{Type: TypeCheckpointSnapshotRequest, CheckpointID: "cp"},
	}
	for _, req := range valid {
		if err := ValidateCaptureRequest(req); err != nil {
			t.Fatalf("%+v: %v", req, err)
		}
	}
	invalid := []Request{
		{Type: TypeCheckpointExportRequest, CheckpointID: "cp", Mode: "local"},
		{Type: TypeCheckpointExportRequest, CheckpointID: "cp", Mode: "bundle"},
		{Type: TypeSnapshotRequest, OutDir: "/output", CheckpointID: "cp"},
		{Type: TypeCheckpointSnapshotRequest, CheckpointID: "cp", ResumeAfter: true},
		{Type: TypeCheckpointSnapshotRequest, CheckpointID: "cp", DiskName: "workspace"},
		{Type: TypeCheckpointExportRequest, CheckpointID: "cp", OutDir: "/output"},
		{Type: TypeCheckpointExportRequest, CheckpointID: "cp", DiskName: "workspace", Mode: "local"},
		{Type: TypeExportRequest},
	}
	for _, req := range invalid {
		if err := ValidateCaptureRequest(req); err == nil {
			t.Fatalf("accepted %+v", req)
		}
	}
}

func TestUnrelatedControlRequestsIgnoreUnknownExtensions(t *testing.T) {
	for _, typ := range []string{TypeUsageRequest, TypeResourceStatsRequest} {
		var req Request
		if err := json.Unmarshal([]byte(`{"type":"`+typ+`","future_field":true}`), &req); err != nil || req.Type != typ {
			t.Fatalf("decode %s: got %q, err %v", typ, req.Type, err)
		}
	}
}
