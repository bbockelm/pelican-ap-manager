package sandboxcheck

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// In enforcing mode with EnforceUsers set, only listed owners' jobs are held;
// the others are checked, counted and logged as in observing mode.
func TestEnforceUsersScopesHolds(t *testing.T) {
	cfg := testConfig(ModeEnforcing)
	cfg.EnforceUsers = []string{"alice"}
	h := newHarness(t, cfg, nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	alice := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/missing")
	bob := idleJob(2, epoch.Add(-time.Hour), "osdf:///ns/missing")
	bob.Owner = "bob"
	fine := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/present")
	jobs := []Job{alice, bob, fine}
	h.confirm(jobs...)

	calls := h.holder.Calls()
	if got := heldIDs(calls); got != "1" {
		t.Fatalf("held %q, want only alice's job 1", got)
	}
	if !strings.Contains(calls[0].constraint, `Owner =?= "alice"`) {
		t.Errorf("constraint %q does not pin the owner", calls[0].constraint)
	}
	if v, _ := h.c.JobVerdict(bob.ID); v.Ready != NotReady {
		t.Errorf("bob's job verdict %+v, want not-ready (checked as in observing mode)", v)
	}
	st := h.c.Stats()
	if st.WouldHoldNotFound != 2 || st.WouldHoldOwners != 2 || st.NotEnforcedJobs != 1 || st.NotEnforcedTotal != 1 ||
		st.HeldNotFoundTotal != 1 || st.HeldDeniedTotal != 0 || st.WouldHoldNotFoundTotal != 2 {
		t.Errorf("stats = %+v", st)
	}
	if n := strings.Count(h.log.all(), "not holding job 2.0 (owner bob, not-found;"); n != 1 {
		t.Errorf("bob's job logged %d times, want once:\n%s", n, h.log.all())
	}

	// Later rounds renew the observation (the hold reason's text changes);
	// bob's job is neither logged nor counted again.
	h.clock.Advance(cfg.TTL + time.Minute)
	h.c.Cycle(context.Background(), jobs)
	h.clock.Advance(cfg.TTL + time.Minute)
	h.c.Cycle(context.Background(), jobs)
	if n := strings.Count(h.log.all(), "not holding job 2.0"); n != 1 {
		t.Errorf("bob's job logged %d times over four cycles, want once", n)
	}
	if st := h.c.Stats(); st.NotEnforcedTotal != 1 || st.WouldHoldNotFoundTotal != 2 || st.NotEnforcedJobs != 1 {
		t.Errorf("stats after more cycles = %+v", st)
	}
	if got := heldIDs(h.holder.Calls()); got != "1" {
		t.Errorf("held %q, want only job 1", got)
	}

	// Widening the list to everyone holds bob's job.
	cfg.EnforceUsers = nil
	h.c.SetConfig(cfg)
	h.c.Cycle(context.Background(), jobs)
	if got := heldIDs(h.holder.Calls()); got != "1,2" {
		t.Errorf("held %q after clearing the list, want 1,2", got)
	}
	if st := h.c.Stats(); st.HeldNotFoundTotal != 2 || st.NotEnforcedJobs != 0 {
		t.Errorf("stats after clearing the list = %+v", st)
	}
}

// A would-hold verdict is logged and counted once per job, although each new
// round changes the hold reason's text.
func TestWouldHoldCountedOncePerVerdict(t *testing.T) {
	cfg := testConfig(ModeObserving)
	h := newHarness(t, cfg, nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/missing")
	h.confirm(job)
	first, _ := h.c.JobVerdict(job.ID)
	for range 3 {
		h.clock.Advance(cfg.TTL + time.Minute)
		h.c.Cycle(context.Background(), []Job{job})
	}
	last, _ := h.c.JobVerdict(job.ID)
	if first.HoldReason == last.HoldReason {
		t.Fatalf("hold reason did not change across rounds; the test needs it to: %q", last.HoldReason)
	}
	if n := strings.Count(h.log.all(), "would hold job 3.0 (owner alice, not-found)"); n != 1 {
		t.Errorf("logged %d times, want once:\n%s", n, h.log.all())
	}
	if st := h.c.Stats(); st.WouldHoldNotFoundTotal != 1 || st.WouldHoldNotFound != 1 || st.NotEnforcedTotal != 0 {
		t.Errorf("stats = %+v, want one would-hold counted once", st)
	}
}

// The per-owner breakdown is bounded and ordered by job count, then owner.
func TestWouldHoldTopOwners(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	var jobs []Job
	for i := range TopOwners + 2 {
		for p := range i + 1 {
			j := idleJob(int64(100+i), epoch.Add(-time.Hour), "osdf:///ns/missing")
			j.ID.Proc = int64(p)
			j.Owner = fmt.Sprintf("user%02d", i)
			jobs = append(jobs, j)
		}
	}
	h.confirm(jobs...)
	st := h.c.Stats()
	if st.WouldHoldOwners != TopOwners+2 {
		t.Errorf("WouldHoldOwners = %d, want %d", st.WouldHoldOwners, TopOwners+2)
	}
	if len(st.WouldHoldTopOwners) != TopOwners {
		t.Fatalf("%d owners listed, want %d", len(st.WouldHoldTopOwners), TopOwners)
	}
	top := st.WouldHoldTopOwners[0]
	if top.Owner != fmt.Sprintf("user%02d", TopOwners+1) || top.Jobs != TopOwners+2 || top.NotFound != top.Jobs || top.Denied != 0 {
		t.Errorf("top owner = %+v", top)
	}
	for i := 1; i < len(st.WouldHoldTopOwners); i++ {
		if st.WouldHoldTopOwners[i].Jobs > st.WouldHoldTopOwners[i-1].Jobs {
			t.Errorf("not ordered: %+v", st.WouldHoldTopOwners)
		}
	}
}
