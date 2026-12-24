package ratelimit

import (
	"strings"
	"testing"
	"time"
)

// TestSameExpressionUndoesTheScheddRewrite: the schedd returns a limit's
// expression with JOB as MY and in its own spelling; that is still the same
// limit.
func TestSameExpressionUndoesTheScheddRewrite(t *testing.T) {
	r := Rule{Name: "r", Origin: OriginStatic, User: "alice", Site: "UCSD",
		Sources: []string{"osdf:///ospool/ligo"}, RateCount: 1, RateWindow: time.Minute}
	sent := r.ClassAdExpression("GLIDEIN_Site")
	stored := strings.ReplaceAll(sent, "JOB.", "MY.")
	stored = strings.ReplaceAll(stored, "=?=", "is")
	stored = strings.ReplaceAll(stored, ", ", ",")
	if !SameExpression(sent, stored) {
		t.Errorf("not the same:\n  %s\n  %s", sent, stored)
	}
	if !SameExpression(`MACHINE.GLIDEIN_Site == "x"`, `(TARGET.glidein_site == "x")`) {
		t.Error("MACHINE and TARGET differ")
	}
	other := r
	other.Site = "PSU"
	if SameExpression(sent, other.ClassAdExpression("GLIDEIN_Site")) {
		t.Error("different sites compare the same")
	}
	if SameExpression(`MY.Owner =?= "a"`, `MY.Owner =?= "A"`) {
		t.Error("string literals compared case-insensitively")
	}
}
