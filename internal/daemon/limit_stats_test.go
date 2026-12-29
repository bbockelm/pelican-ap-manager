package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	htcondor "github.com/htcondor/golang-htcondor"
)

// TestInstalledStatsDistinguishNotMatchingFromNotThrottling is the operator's
// question: my rule is configured, so is it doing anything?
//
// Before these counters were read, the two answers looked identical. A limit
// whose expression matches no job in the queue -- the rule names the wrong user,
// or its expression fails to evaluate -- throttles nothing and is silent. A
// limit that matches every job but has never exceeded its rate also throttles
// nothing and is equally silent. Meanwhile the per-poll line kept reporting
// "installable=2" in both cases, because that counts what the daemon intends,
// not what the schedd is doing.
//
// JobsAllowed is what separates them, and the schedd has been returning it on
// every query the daemon already makes.
func TestInstalledStatsDistinguishNotMatchingFromNotThrottling(t *testing.T) {
	ctx := context.Background()

	install := func(t *testing.T) (*limitManager, *fakeSchedd, string) {
		t.Helper()
		f := newFakeSchedd()
		m := newTestLimitManager(t, f)
		if err := m.reconcile(ctx, []ratelimit.Rule{testRule(1)}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		var uuid string
		for id := range f.installed {
			uuid = id
		}
		if uuid == "" {
			t.Fatal("nothing installed")
		}
		return m, f, uuid
	}

	t.Run("matching nothing", func(t *testing.T) {
		m, _, _ := install(t)
		if err := m.refreshLimitStats(ctx); err != nil {
			t.Fatalf("refresh: %v", err)
		}
		st := m.installedStats()
		if st.Installed != 1 {
			t.Errorf("Installed = %d, want 1", st.Installed)
		}
		if st.Allowed != 0 || st.Skipped != 0 {
			t.Errorf("allowed=%d skipped=%d, want both zero for a limit that matched nothing",
				st.Allowed, st.Skipped)
		}
	})

	t.Run("matching but under the rate", func(t *testing.T) {
		m, f, uuid := install(t)
		f.installed[uuid].JobsAllowed = 7 // the schedd let seven jobs through
		if err := m.refreshLimitStats(ctx); err != nil {
			t.Fatalf("refresh: %v", err)
		}
		st := m.installedStats()
		if st.Allowed != 7 {
			t.Errorf("Allowed = %d, want 7 -- without this the operator cannot tell this apart from a rule matching nothing", st.Allowed)
		}
		if st.Skipped != 0 {
			t.Errorf("Skipped = %d, want 0: under the rate, nothing is held back", st.Skipped)
		}
	})

	t.Run("throttling", func(t *testing.T) {
		m, f, uuid := install(t)
		f.installed[uuid].JobsAllowed = 1
		f.installed[uuid].JobsSkipped = 4
		f.installed[uuid].MatchesIgnored = 4
		f.installed[uuid].LastIgnored = 1_700_000_000
		if err := m.refreshLimitStats(ctx); err != nil {
			t.Fatalf("refresh: %v", err)
		}
		st := m.installedStats()
		if st.Allowed != 1 || st.Skipped != 4 || st.Ignored != 4 {
			t.Errorf("allowed=%d skipped=%d ignored=%d, want 1/4/4", st.Allowed, st.Skipped, st.Ignored)
		}
	})
}

// TestInstalledStatsReportTheScheddNotTheIntent: a limit the schedd has dropped
// must stop being counted as installed. The daemon still wants it -- it stays in
// the rule set and is reinstalled next cycle -- but reporting it as installed in
// the meantime is the exact reassurance an operator must not be given.
func TestInstalledStatsReportTheScheddNotTheIntent(t *testing.T) {
	ctx := context.Background()
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	if err := m.reconcile(ctx, []ratelimit.Rule{testRule(1)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if st := m.installedStats(); st.Installed != 1 {
		t.Fatalf("Installed = %d after reconcile, want 1", st.Installed)
	}

	// The lease runs out while the daemon is not looking.
	clear(f.installed)
	if err := m.refreshLimitStats(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if st := m.installedStats(); st.Installed != 0 {
		t.Errorf("Installed = %d after the schedd dropped the limit, want 0", st.Installed)
	}
}

// TestLastHitFollowsSkipsWhenNoMatchIsIgnored: once a limit's jobs are held
// back, the schedd mostly stops asking the negotiator for matches for them, so
// LastIgnored stops moving while JobsSkipped keeps growing. The last hit must
// follow the skips, or a limit that is still holding jobs back looks idle and
// a dynamic rule is retired while it throttles.
func TestLastHitFollowsSkipsWhenNoMatchIsIgnored(t *testing.T) {
	ctx := context.Background()
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(1)
	if err := m.reconcile(ctx, []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var lim *htcondor.StartupLimit
	for _, l := range f.installed {
		lim = l
	}
	ignoredAt := time.Now().Add(-time.Hour).Truncate(time.Second)
	lim.JobsSkipped = 4
	lim.MatchesIgnored = 1
	lim.LastIgnored = ignoredAt.Unix()
	if err := m.refreshLimitStats(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	first, _ := m.lastHitOf(rule.LimitName())

	// Skips keep coming; no match is ignored.
	lim.JobsSkipped = 9
	before := time.Now()
	if err := m.refreshLimitStats(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	hit, ok := m.lastHitOf(rule.LimitName())
	if !ok {
		t.Fatal("limit not tracked")
	}
	if hit.Before(before) {
		t.Errorf("last hit = %v, want at or after %v: skips grew from 4 to 9 (LastIgnored is still %v)",
			hit, before, ignoredAt)
	}

	// Nothing new: the last hit stays put.
	if err := m.refreshLimitStats(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if again, _ := m.lastHitOf(rule.LimitName()); !again.Equal(hit) {
		t.Errorf("last hit moved from %v to %v with no new skip", hit, again)
	}
	if !first.After(ignoredAt) {
		t.Errorf("first refresh: last hit = %v, want the skips (0 -> 4) to count, not LastIgnored %v", first, ignoredAt)
	}
}

// TestAdoptedSkipsAreNotNewHits: after a restart the daemon adopts a limit
// with skips counted before it started. Those are not hits now; only the
// schedd's LastIgnored says anything about when they happened.
func TestAdoptedSkipsAreNotNewHits(t *testing.T) {
	ctx := context.Background()
	f := newFakeSchedd()
	rule := testRule(1)
	ignoredAt := time.Now().Add(-time.Hour).Truncate(time.Second)
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: rule.LimitName(),
		Expression: rule.ClassAdExpression("GLIDEIN_Site"),
		RateCount:  1, RateWindow: 60,
		ExpiresAt:   time.Now().Add(time.Hour).Unix(),
		JobsSkipped: 50, MatchesIgnored: 3, LastIgnored: ignoredAt.Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.refreshLimitStats(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if hit, _ := m.lastHitOf(rule.LimitName()); !hit.Equal(ignoredAt) {
		t.Errorf("last hit = %v after adopting a limit with 50 old skips, want LastIgnored %v", hit, ignoredAt)
	}
}
