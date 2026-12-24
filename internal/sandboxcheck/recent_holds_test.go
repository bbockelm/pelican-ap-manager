package sandboxcheck

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Each hold call is recorded: its jobs, how many were held, the reason, and
// the failure's category when it failed.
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
		!strings.HasPrefix(got.Reason, HoldReasonPrefix) || got.Failure != "" || !got.At.Equal(h.clock.Now()) {
		t.Errorf("record %+v", got)
	}

	h.holder.mu.Lock()
	h.holder.err = errors.New("schedd refused")
	h.holder.mu.Unlock()
	h.confirm(idleJob(11, epoch.Add(-time.Hour), "osdf:///ns/gone"))
	holds = h.c.Stats().RecentHolds
	if len(holds) != 2 || holds[0].Jobs[0] != (JobID{Cluster: 11}) || holds[0].Held != 0 || holds[0].Failure != HoldFailureError {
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

// A failed hold is recorded by category; the error's text, which can carry
// what the schedd or collector said, goes to the log and nowhere else.
func TestRecentHoldsKeepErrorTextOut(t *testing.T) {
	const remote = `SECMAN:2010:Received "DENIED" from server for user alice@ap1 using method TOKEN; schedd at <10.0.0.5:9618?sock=schedd_1_2>`
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	h.holder.mu.Lock()
	h.holder.err = fmt.Errorf("holding: %w", errors.New(remote))
	h.holder.mu.Unlock()

	h.confirm(idleJob(12, epoch.Add(-time.Hour), "osdf:///ns/missing"))
	holds := h.c.Stats().RecentHolds
	if len(holds) != 1 {
		t.Fatalf("recent holds %+v, want 1", holds)
	}
	if rec := fmt.Sprintf("%+v", holds[0]); strings.Contains(rec, "DENIED") || strings.Contains(rec, "10.0.0.5") {
		t.Errorf("hold record carries the error's text: %s", rec)
	}
	if !strings.Contains(h.log.all(), "10.0.0.5") {
		t.Errorf("the error's text is not in the log:\n%s", h.log.all())
	}
}

// HoldFailure names a category from the error's type or sentinel.
func TestHoldFailureCategories(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, ""},
		{fmt.Errorf("%w: x", ErrNothingHeld), HoldFailureNothingHeld},
		{fmt.Errorf("%w: x", ErrHoldDenied), HoldFailureDenied},
		{fmt.Errorf("%w: x", ErrLocateSchedd), HoldFailureLocate},
		{fmt.Errorf("dial: %w", context.DeadlineExceeded), HoldFailureTimeout},
		{errors.New(`SECMAN:2010:Received "DENIED"`), HoldFailureError},
	} {
		if got := HoldFailure(tc.err); got != tc.want {
			t.Errorf("HoldFailure(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
