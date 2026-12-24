package hookapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// Every answer is counted under the status it carried, and timed.
func TestAnswersCountedByStatus(t *testing.T) {
	const alice, bob = 1000, 1001
	jobs := fakeJobs{
		{Cluster: 1}: {ID: sandboxcheck.JobID{Cluster: 1}, Owner: "alice"},
		{Cluster: 2}: {ID: sandboxcheck.JobID{Cluster: 2}, Owner: "bob"},
	}
	lookup := func(_ context.Context, name string) (int, error) {
		switch name {
		case "alice":
			return alice, nil
		case "bob":
			return bob, nil
		}
		return -1, errors.New("no such user")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prep := NewPreparer(ctx, testConfig(), sandboxcheck.NewProber("https://fed.invalid", nil), nil, nil, nil)
	srv := NewServer(prep, jobs, lookup, nil)
	srv.selfUID = -5
	h := srv.Handler()

	call := func(body string, uid int, hasPeer bool) int {
		req := httptest.NewRequest(http.MethodPost, shadowhook.PreparePath, strings.NewReader(body))
		if hasPeer {
			req = req.WithContext(context.WithValue(req.Context(), peerKey{}, peer{uid: uid, ok: true}))
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	call(`{"cluster":1}`, alice, true) // ok
	call(`{"cluster":2}`, alice, true) // denied: not alice's
	call(`{"cluster":1}`, 0, false)    // denied: no peer credentials
	call(`{"cluster":9}`, alice, true) // unknown-job
	call(`{"cluster":`, alice, true)   // error: unreadable

	st := prep.Stats()
	want := map[string]int64{
		shadowhook.StatusOK:         1,
		shadowhook.StatusPartial:    0,
		shadowhook.StatusFailed:     0,
		shadowhook.StatusDenied:     2,
		shadowhook.StatusUnknownJob: 1,
		shadowhook.StatusError:      1,
	}
	for status, n := range want {
		if st.Answers[status] != n {
			t.Errorf("answers[%s] = %d, want %d", status, st.Answers[status], n)
		}
	}
	if _, ok := st.Answers[shadowhook.StatusUnavailable]; ok {
		t.Error("counted unavailable, which only the hook itself reports")
	}
	if st.Requests != 5 || st.LatencySamples != 5 {
		t.Errorf("requests %d, latency samples %d; want 5 and 5", st.Requests, st.LatencySamples)
	}
	if st.LastAnswer.IsZero() || time.Since(st.LastAnswer) > time.Minute {
		t.Errorf("last answer %v", st.LastAnswer)
	}
	if st.LatencyP50 > st.LatencyP90 || st.LatencyP90 > st.LatencyMax {
		t.Errorf("latency p50 %v p90 %v max %v out of order", st.LatencyP50, st.LatencyP90, st.LatencyMax)
	}
}

// The latency figures cover the most recent latencyWindow answers.
func TestLatencyCoversRecentAnswers(t *testing.T) {
	var c counters
	now := time.Now()
	for i := range latencyWindow + 500 {
		c.answered(shadowhook.StatusOK, time.Duration(i)*time.Millisecond, now)
	}
	st := c.snapshot()
	if st.LatencySamples != latencyWindow {
		t.Fatalf("samples %d, want %d", st.LatencySamples, latencyWindow)
	}
	// The last 1000 answers took 500ms..1499ms.
	if st.LatencyMax != 1499*time.Millisecond || st.LatencyP50 != 999*time.Millisecond || st.LatencyP90 != 1399*time.Millisecond {
		t.Errorf("p50 %v p90 %v max %v; want 999ms 1399ms 1499ms", st.LatencyP50, st.LatencyP90, st.LatencyMax)
	}
	if st.Answers[shadowhook.StatusOK] != latencyWindow+500 {
		t.Errorf("ok answers %d", st.Answers[shadowhook.StatusOK])
	}
}

// Inputs, checksums reported and failed checksum lookups are counted.
func TestChecksumOutcomesCounted(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt, osdf:///test/b.txt"), locationEP("lat=1,long=2"))
	if len(resp.Checksums) != 2 {
		t.Fatalf("checksums %+v", resp.Checksums)
	}

	f.set(func(f *fakeFed) { f.originStatus = http.StatusInternalServerError })
	resp = p.Prepare(context.Background(), testJob("osdf:///test/c.txt"), locationEP("lat=1,long=2"))
	if len(resp.Checksums) != 0 {
		t.Fatalf("checksums from a failing origin: %+v", resp.Checksums)
	}

	st := p.Stats()
	if st.Inputs != 3 || st.ChecksumsReported != 2 || st.ChecksumLookupsFailed != 1 {
		t.Errorf("inputs %d, reported %d, failed lookups %d; want 3, 2, 1", st.Inputs, st.ChecksumsReported, st.ChecksumLookupsFailed)
	}
}
