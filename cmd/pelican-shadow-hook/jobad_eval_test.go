package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestJobAdExpressionsAreNotEvaluated: a MachineAttr*0 expression that is
// exponential to evaluate must not keep the hook past its timeout.
func TestJobAdExpressionsAreNotEvaluated(t *testing.T) {
	for _, depth := range []int{16, 20, 24, 28} {
		var b strings.Builder
		b.WriteString("ClusterId = 1\nProcId = 0\n")
		b.WriteString("MachineAttrPelicanClientLocation0 = ifThenElse(B1 >= 0, \"ip=128.104.1.1\", \"x\")\n")
		for i := 1; i < depth; i++ {
			fmt.Fprintf(&b, "B%d = B%d + B%d\n", i, i+1, i+1)
		}
		fmt.Fprintf(&b, "B%d = 1\n", depth)
		start := time.Now()
		out := run(strings.NewReader(b.String()), "/nonexistent/sock", 100*time.Millisecond)
		el := time.Since(start)
		s, _ := out.EvaluateAttrString("PelicanHookStatus")
		t.Logf("depth %d: hook returned %q after %s with a 100ms timeout", depth, s, el)
		if el > 2*time.Second {
			t.Errorf("depth %d: hook ran %s with a 100ms -timeout", depth, el)
			return
		}
	}
}

// TestSelfReferencingMachineAttr: a self-referencing MachineAttr must not
// crash the hook.
func TestSelfReferencingMachineAttr(t *testing.T) {
	ad := "ClusterId = 1\nProcId = 0\nMachineAttrX0 = MachineAttrX0\nMachineAttrY0 = strcat(MachineAttrZ0, \"a\")\nMachineAttrZ0 = strcat(MachineAttrY0, \"b\")\n"
	out := run(strings.NewReader(ad), "/nonexistent/sock", 100*time.Millisecond)
	s, _ := out.EvaluateAttrString("PelicanHookStatus")
	t.Logf("status %q", s)
}
