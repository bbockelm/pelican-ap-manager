package hookapi

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// TestVariantSpellingsShareOneChecksum: osdf:///x and pelican://<osdf
// discovery host>/x are one object to the plugin: one origin lookup, one
// checksum entry.
func TestVariantSpellingsShareOneChecksum(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	fedHost := strings.TrimPrefix(f.fed.URL, "https://")
	job := testJob("osdf:///test/a.txt, osdf://test/a.txt, pelican://" + fedHost + "/test/a.txt")
	resp := p.Prepare(context.Background(), job, shadowhook.EPInfo{})
	if len(resp.Checksums) != 1 || resp.Checksums[0].URL != "osdf:///test/a.txt" {
		t.Errorf("checksums %+v; want one entry for the object", resp.Checksums)
	}
	if n := f.originHeads.Load(); n != 1 {
		t.Errorf("origin asked %d times for one object", n)
	}
}

// TestAnswerArrivesByTheHookDeadline: with a budget longer than the hook's
// timeout and a slow director, the answer still arrives before the deadline
// the hook sent.
func TestAnswerArrivesByTheHookDeadline(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.directorDelay = 5 * time.Second })
	cfg := testConfig()
	cfg.Budget = 10 * time.Second
	sock, cancel := serveHookAPI(t, f, cfg, 1)
	defer cancel()

	const hookTimeout = 2 * time.Second
	start := time.Now()
	deadline := start.Add(hookTimeout)
	ctx, c := context.WithDeadline(context.Background(), deadline)
	defer c()
	resp, err := shadowhook.Call(ctx, sock, shadowhook.Request{Cluster: 1, EP: locationEP("ip=128.104.1.1"), DeadlineUnixMilli: deadline.UnixMilli()})
	if err != nil {
		t.Fatalf("no answer within the hook's %s timeout (budget %s): %v", hookTimeout, cfg.Budget, err)
	}
	if resp.Status != shadowhook.StatusPartial {
		t.Errorf("status %s, want partial", resp.Status)
	}
	if el := time.Since(start); el > hookTimeout-hookMargin/2 {
		t.Errorf("answered after %s; the hook gives up at %s", el, hookTimeout)
	}
}

// TestPrestagesPerJobAreCapped: one job with many inputs starts at most
// maxPrestagesPerJob prestages.
func TestPrestagesPerJobAreCapped(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	var in []string
	for i := range 6 {
		in = append(in, fmt.Sprintf("osdf:///test/o%d", i))
	}
	resp := p.Prepare(context.Background(), testJob(strings.Join(in, ",")), locationEP("ip=128.104.1.1"))
	if resp.PrestageStarted != maxPrestagesPerJob || resp.Prestage != shadowhook.PrestagePartial {
		t.Errorf("started %d prestages (%s) for 6 inputs at 2 caches; want %d, partial", resp.PrestageStarted, resp.Prestage, maxPrestagesPerJob)
	}
	time.Sleep(100 * time.Millisecond)
	if n := f.prestages.Load(); n > maxPrestagesPerJob {
		t.Errorf("caches saw %d prestages", n)
	}
}
