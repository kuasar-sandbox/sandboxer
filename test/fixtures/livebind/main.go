// live-bind exercises the public SDK/ctl transfer against a running VM. It is
// an E2E fixture, not an additional product command or orchestration interface.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func main() {
	path := flag.String("ctl", "", "runtime ctl socket")
	request := flag.String("request", "", "BindDisk JSON request")
	descriptors := flag.String("fds", "", "comma-separated inherited descriptors")
	flag.Parse()
	err := func() error {
		data, err := os.ReadFile(*request)
		if err != nil {
			return err
		}
		var req ctl.BindDiskRequest
		if err := json.Unmarshal(data, &req); err != nil {
			return err
		}
		var files []*os.File
		defer func() {
			for _, file := range files {
				file.Close()
			}
		}()
		if *descriptors != "" {
			for _, raw := range strings.Split(*descriptors, ",") {
				fd, err := strconv.Atoi(raw)
				if err != nil || fd < 0 {
					return fmt.Errorf("invalid descriptor %q", raw)
				}
				files = append(files, os.NewFile(uintptr(fd), "live-bind-input"))
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return ctl.BindDiskWithFiles(ctx, *path, req, files)
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
