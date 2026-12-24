package sandboxcheck

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestLastIdleVerdictOutlivesIdleForTheGracePeriod(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	h.fed.setOrigin("/ns/a", http.StatusPartialContent)
	job := idleJob(10, epoch.Add(-time.Hour), "osdf:///ns/a")
	other := idleJob(11, epoch.Add(-time.Hour), "osdf:///ns/a")
	h.c.Cycle(context.Background(), []Job{job, other})
	if v, ok := h.c.LastIdleVerdict(job.ID); !ok || v.Ready != Ready {
		t.Fatalf("idle verdict %+v %v, want ready", v, ok)
	}

	// job starts running; other leaves the queue.
	running := job
	running.Status = 2
	h.clock.Advance(time.Minute)
	h.c.Cycle(context.Background(), []Job{running})
	if _, ok := h.c.JobVerdict(job.ID); ok {
		t.Error("JobVerdict reports a running job")
	}
	if v, ok := h.c.LastIdleVerdict(job.ID); !ok || v.Ready != Ready {
		t.Errorf("running job: last idle verdict %+v %v, want the idle one", v, ok)
	}
	if _, ok := h.c.LastIdleVerdict(other.ID); ok {
		t.Error("a job that left the queue kept its verdict")
	}

	// Still readable just inside the grace period, gone after it.
	h.clock.Advance(DepartedGrace - time.Second)
	if _, ok := h.c.LastIdleVerdict(job.ID); !ok {
		t.Error("verdict dropped inside the grace period")
	}
	h.clock.Advance(time.Second)
	if _, ok := h.c.LastIdleVerdict(job.ID); ok {
		t.Error("verdict readable after the grace period")
	}
	h.c.Cycle(context.Background(), []Job{running})
	if n := len(h.c.departed); n != 0 {
		t.Errorf("%d departed verdicts kept past the grace period", n)
	}
}
