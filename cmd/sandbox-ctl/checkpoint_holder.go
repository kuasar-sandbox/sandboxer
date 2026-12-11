package main

import (
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

func checkpointHolderInputs(g checkpoint.Manifest, directoryFD string, disks []string, memory *os.File) (artifact.CheckpointInputs, func() error, error) {
	inputs := artifact.CheckpointInputs{Disks: map[string]artifact.CheckpointDiskFiles{}}
	var files []*os.File
	seen := map[int]bool{}
	if memory != nil {
		seen[int(memory.Fd())] = true
	}
	close := func() error {
		var err error
		for _, f := range files {
			err = errors.Join(err, f.Close())
		}
		files = nil
		return err
	}
	file := func(raw string) (*os.File, error) {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 3 || seen[n] {
			return nil, holder.ErrProtocol
		}
		seen[n] = true
		f := os.NewFile(uintptr(n), "checkpoint-inherited")
		files = append(files, f)
		return f, nil
	}
	var err error
	if directoryFD != "" {
		inputs.Directory, err = file(directoryFD)
		if err != nil {
			return inputs, close, err
		}
	}
	for _, raw := range disks {
		fields := strings.Split(raw, ":")
		if len(fields) != 4 {
			return inputs, close, holder.ErrProtocol
		}
		if _, ok := inputs.Disks[fields[0]]; ok {
			return inputs, close, holder.ErrConflict
		}
		if _, err = g.DiskByID(fields[0]); err != nil {
			return inputs, close, err
		}
		data, err := file(fields[1])
		if err != nil {
			return inputs, close, err
		}
		lock, err := file(fields[2])
		if err != nil {
			return inputs, close, err
		}
		var dirty *os.File
		if fields[3] != "-" {
			dirty, err = file(fields[3])
			if err != nil {
				return inputs, close, err
			}
		}
		inputs.Disks[fields[0]] = artifact.CheckpointDiskFiles{Data: data, Lock: lock, Dirty: dirty}
	}
	return inputs, close, nil
}
