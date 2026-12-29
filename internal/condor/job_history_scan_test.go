package condor

import (
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/bbockelm/pelican-ap-manager/internal/state"
)

// A job-history ad as the schedd writes it: no EpochWriteDate and no
// RunInstanceID, which only epoch-history ads carry.
func jobHistoryAd(t *testing.T, cluster, proc int, entered int64) *classad.ClassAd {
	t.Helper()
	ad := classad.New()
	for name, v := range map[string]any{
		"ClusterId":            cluster,
		"ProcId":               proc,
		"JobStatus":            4,
		"EnteredCurrentStatus": entered,
	} {
		if err := ad.Set(name, v); err != nil {
			t.Fatal(err)
		}
	}
	return ad
}

func isTrue(t *testing.T, ad *classad.ClassAd, expr string) bool {
	t.Helper()
	e, err := classad.ParseExpr(expr)
	if err != nil {
		t.Fatalf("parsing %q: %v", expr, err)
	}
	b, err := e.Eval(ad).BoolValue()
	return err == nil && b
}

func TestJobHistorySinceExprStopsOnJobHistoryAds(t *testing.T) {
	cutoff := time.Unix(1_700_000_000, 0)
	since := state.EpochID{ClusterID: 20, ProcID: 0}
	expr := jobHistorySinceExpr(cutoff, since)

	if !isTrue(t, jobHistoryAd(t, 20, 0, cutoff.Unix()+600), expr) {
		t.Errorf("%q does not stop at the last ad read (20.0)", expr)
	}
	if !isTrue(t, jobHistoryAd(t, 7, 3, cutoff.Unix()-1), expr) {
		t.Errorf("%q does not stop at an ad older than the cutoff", expr)
	}
	if isTrue(t, jobHistoryAd(t, 21, 4, cutoff.Unix()+600), expr) {
		t.Errorf("%q stops at a new ad (21.4)", expr)
	}
	// A job that finished after a newer cluster's job is still read: only
	// the exact last ad stops the scan.
	if isTrue(t, jobHistoryAd(t, 20, 1, cutoff.Unix()+600), expr) {
		t.Errorf("%q stops at 20.1, another proc of the last cluster", expr)
	}

	// The epoch-history form is never true on a job-history ad, which is
	// why the schedd path read to its limit on every poll.
	if old := sinceExpr(cutoff, since); isTrue(t, jobHistoryAd(t, 20, 0, cutoff.Unix()-1), old) {
		t.Errorf("sinceExpr %q unexpectedly stops on a job-history ad", old)
	}
}

func TestJobHistorySinceExprBounds(t *testing.T) {
	cutoff := time.Unix(1_700_000_000, 0)
	if got := jobHistorySinceExpr(time.Time{}, state.EpochID{}); got != "" {
		t.Errorf("unbounded = %q, want empty", got)
	}
	if got, want := jobHistorySinceExpr(cutoff, state.EpochID{}), "(EnteredCurrentStatus < 1700000000)"; got != want {
		t.Errorf("cutoff only = %q, want %q", got, want)
	}
}

func TestJobHistoryConstraintSelectsJobHistoryAds(t *testing.T) {
	cutoff := time.Unix(1_700_000_000, 0)
	since := state.EpochID{ClusterID: 20, ProcID: 0}
	c := jobHistoryConstraint(cutoff, since)

	if !isTrue(t, jobHistoryAd(t, 21, 0, cutoff.Unix()+60), c) {
		t.Errorf("%q leaves out a recent job-history ad", c)
	}
	if isTrue(t, jobHistoryAd(t, 21, 0, cutoff.Unix()-60), c) {
		t.Errorf("%q includes an ad older than the cutoff", c)
	}
	if got := jobHistoryConstraint(time.Time{}, state.EpochID{}); got != "true" {
		t.Errorf("unbounded = %q, want \"true\"", got)
	}

	// The epoch-history constraint selects nothing from job history.
	if old := mirrorConstraint(cutoff, since); isTrue(t, jobHistoryAd(t, 21, 0, cutoff.Unix()+60), old) {
		t.Errorf("mirrorConstraint %q unexpectedly matches a job-history ad", old)
	}
}
