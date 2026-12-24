package sandboxcheck

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Each hold call is recorded: its jobs, how many were held, the reason, and
// the error when it failed.
func TestRecentHoldsRecorded(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	h.fed.setOrigin("/ns/gone", http.StatusNotFound)

	h.confirm(idleJob(10, epoch.Add(-time.Hour), "osdf:///ns/missing"))
	holds := h.c.Stats().RecentHolds
	if len(holds) != 1 {
		t.Fatalf("recent holds %+v, want 1", holds)
	}
	got := holds[0]
	if got.JobCount != 1 || got.Held != 1 || len(got.Jobs) != 1 || got.Jobs[0] != (JobID{Cluster: 10}) ||
		!strings.HasPrefix(got.Reason, HoldReasonPrefix) || got.Error != "" || !got.At.Equal(h.clock.Now()) {
		t.Errorf("record %+v", got)
	}

	h.holder.mu.Lock()
	h.holder.err = errors.New("schedd refused")
	h.holder.mu.Unlock()
	h.confirm(idleJob(11, epoch.Add(-time.Hour), "osdf:///ns/gone"))
	holds = h.c.Stats().RecentHolds
	if len(holds) != 2 || holds[0].Jobs[0] != (JobID{Cluster: 11}) || holds[0].Held != 0 || holds[0].Error != "schedd refused" {
		t.Errorf("after a failed hold, newest first: %+v", holds)
	}
}

// The record is bounded: the newest maxRecentHolds calls, each listing at
// most maxRecordedJobs jobs.
func TestRecentHoldsBounded(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	many := make([]JobID, maxRecordedJobs+5)
	for i := range many {
		many[i] = JobID{Cluster: int64(i)}
	}
	h.c.mu.Lock()
	for i := range maxRecentHolds + 5 {
		h.c.recordHold(many, fmt.Sprintf("reason %d", i), len(many), nil)
	}
	h.c.mu.Unlock()

	holds := h.c.Stats().RecentHolds
	if len(holds) != maxRecentHolds {
		t.Fatalf("%d records, want %d", len(holds), maxRecentHolds)
	}
	if holds[0].Reason != fmt.Sprintf("reason %d", maxRecentHolds+4) {
		t.Errorf("newest record is %q", holds[0].Reason)
	}
	if len(holds[0].Jobs) != maxRecordedJobs || holds[0].JobCount != len(many) {
		t.Errorf("record lists %d of %d jobs; want %d of %d", len(holds[0].Jobs), holds[0].JobCount, maxRecordedJobs, len(many))
	}
}
