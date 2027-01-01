package sandbox

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

var testHolderBinary string

// Capture and Live attachment launch the shipped standalone command. Keep a
// single real binary per test process, including the process-boundary cases.
func TestMain(m *testing.M) {
	if inherited := os.Getenv("KUASAR_TEST_HOLDER_BINARY"); inherited != "" {
		testHolderBinary = inherited
		os.Exit(m.Run())
	}
	directory, err := os.MkdirTemp("", "sandbox-holder-tests-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	testHolderBinary = filepath.Join(directory, "sandbox-ctl")
	command := exec.Command("../../scripts/with-cli-workspace.sh", filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-o", testHolderBinary, "./cmd/sandbox-ctl")
	if output, err := command.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build holder: %v: %s\n", err, output)
		os.RemoveAll(directory)
		os.Exit(1)
	}
	os.Setenv("KUASAR_TEST_HOLDER_BINARY", testHolderBinary)
	code := m.Run()
	os.RemoveAll(directory)
	os.Exit(code)
}
