//go:build !linux || !amd64

package main

import (
	"fmt"
	"os"
)

func gvisorCmd([]string) int {
	fmt.Fprintln(os.Stderr, "gvisor requires linux/amd64")
	return 1
}
