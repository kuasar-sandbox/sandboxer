package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// A managed FD lives in a dedicated process. Its control stream is private,
// and reports are only sent to the admitting process, never to stdout.
type publishGate struct {
	control   net.Conn
	selection live.GateSelection
	deadline  time.Time
}

func openPublishGate(fd int) (*publishGate, error) {
	file := os.NewFile(uintptr(fd), "Live publication gate")
	if file == nil {
		return nil, errors.New("missing Live control descriptor")
	}
	defer file.Close()
	c, err := net.FileConn(file)
	if err != nil {
		return nil, err
	}
	if _, ok := c.(*net.UnixConn); !ok {
		c.Close()
		return nil, errors.New("Live control requires a Unix socket")
	}
	// EOF on conductor death also cancels a child still awaiting PREPARE.
	selection, until, err := live.PrepareGate(c, os.Getenv("KUASAR_LIVE_PREPARE_TYPE") == "1")
	if err != nil {
		c.Close()
		return nil, err
	}
	return &publishGate{control: c, selection: selection, deadline: until}, nil
}

func (g *publishGate) plan(ctx context.Context, p *artifact.Publisher, src artifact.FrozenPublishSource, opts artifact.RewriteOptions) (*artifact.LivePlan, error) {
	if g == nil {
		return p.PlanLive(ctx, src, opts)
	}
	if src.DiskName != g.selection.DiskName {
		return nil, errors.New("Live disk selection mismatch")
	}
	child, cancel := context.WithDeadline(ctx, g.deadline)
	defer cancel()
	return p.PlanCheckpointLive(child, src, g.selection.SandboxID, g.selection.CheckpointID)
}

func (g *publishGate) release(data net.Conn, p *artifact.LivePlan) error {
	var report any = p.Report
	if p.Disk != nil {
		report = struct {
			Disk   artifact.DiskV1         `json:"disk"`
			Report artifact.LiveDiskReport `json:"report"`
		}{*p.Disk, p.DiskReport}
	}
	ready, err := json.Marshal(report)
	if err != nil {
		return err
	}
	if err = live.ReleaseGate(g.control, data, ready, g.deadline); err != nil {
		return err
	}
	_ = g.control.Close()
	return nil
}
