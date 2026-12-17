package checkpointmode

import (
	"bytes"
	"log"
	"strings"
	"testing"
)

func TestLegacyDiagnosticOncePerInstance(t *testing.T) {
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	for _, v := range []struct {
		legacy, want string
		warn         int
	}{{"", "local", 0}, {"local", "local", 1}, {"bundle", "bundle", 1}, {"bundle", "bundle", 1}} {
		out.Reset()
		mode, err := ForInstance(true, v.legacy)
		if err != nil || mode != v.want {
			t.Fatalf("%q: %q %v", v.legacy, mode, err)
		}
		for range 3 {
			if _, err := Normalize(true, mode); err != nil {
				t.Fatal(err)
			}
		}
		if strings.Count(out.String(), "deprecated") != v.warn || v.warn != 0 && (!strings.Contains(out.String(), "BindDisk") || !strings.Contains(out.String(), "local")) {
			t.Fatalf("%q: %q", v.legacy, out.String())
		}
	}
}
