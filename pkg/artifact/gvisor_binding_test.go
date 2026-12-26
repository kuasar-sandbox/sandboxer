package artifact

import (
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestGVisorCheckpointParentIdentity(t *testing.T) {
	cfg := `{"abi":"kuasar-sentry-v1","arch":"amd64","memory_file_bytes":1073741824,"build":"first","control_id":"1234567890abcdef1234567890abcdef","cpus":2,"capacity_bytes":536870912,"budget":268435456}`
	id, err := memoryBinding([]byte(cfg), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := memoryBinding([]byte(cfg), 2<<30); err == nil {
		t.Fatal("incorrect MemoryFile domain accepted")
	}
	for _, bad := range []string{"kuasar-sentry-v1", "amd64"} {
		if _, err := memoryBinding([]byte(strings.Replace(cfg, bad, "other", 1)), 1<<30); err == nil {
			t.Fatal("incompatible ABI accepted")
		}
	}
	changedBudget, err := memoryBinding([]byte(strings.Replace(cfg, "268435456", "134217728", 1)), 1<<30)
	if err != nil || changedBudget != id {
		t.Fatal("a different budget must preserve ancestry")
	}
	for _, change := range [][2]string{{"first", "second"}, {"1234567890abcdef", "0234567890abcdef"}, {`"cpus":2`, `"cpus":4`}, {"536870912", "1073741824"}} {
		parent, err := memoryBinding([]byte(strings.Replace(cfg, change[0], change[1], 1)), 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		config := &snapshot.Config{Executor: "gvisor"}
		frame := memoryOpenFrame{sentry: id, config: config, parents: []*memoryOpenNode{{sentry: parent, config: config}}}
		if _, _, err := frame.compose(t.Context()); err == nil || !strings.Contains(err.Error(), "identity mismatch") {
			t.Fatal("accepted wrong parent", change, err)
		}
	}
}
