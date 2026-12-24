package daemon

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/bbockelm/pelican-ap-manager/internal/config"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	"github.com/bbockelm/pelican-ap-manager/internal/state"
	htcondor "github.com/htcondor/golang-htcondor"
	condorconfig "github.com/htcondor/golang-htcondor/config"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

// fakeSchedd records what the limit manager asks of the schedd and lets a test
// decide what the schedd holds. It is the piece that was missing: without it,
// every reconcile path needed a live HTCondor, so nothing checked the lease.
type fakeSchedd struct {
	pushes []*htcondor.StartupLimitRequest

	// installed is what a query returns, keyed by UUID. A test can empty it to
	// simulate a lease running out.
	installed map[string]*htcondor.StartupLimit

	nextUUID int
	pushErr  error
	queryErr error

	// maxExpiration, when set, caps the granted lease the way the schedd's
	// STARTUP_LIMIT_MAX_EXPIRATION does.
	maxExpiration time.Duration
}

func newFakeSchedd() *fakeSchedd {
	return &fakeSchedd{installed: map[string]*htcondor.StartupLimit{}}
}

func (f *fakeSchedd) CreateStartupLimit(_ context.Context, req *htcondor.StartupLimitRequest) (string, error) {
	f.pushes = append(f.pushes, req)
	if f.pushErr != nil {
		return "", f.pushErr
	}
	uuid := req.UUID
	if uuid == "" {
		f.nextUUID++
		uuid = fmt.Sprintf("uuid-%d", f.nextUUID)
	}
	lease := time.Duration(req.Expiration) * time.Second
	if f.maxExpiration > 0 && lease > f.maxExpiration {
		lease = f.maxExpiration
	}
	// The schedd stores JOB.x as MY.x and unparses in its own spelling.
	stored := strings.ReplaceAll(strings.ReplaceAll(req.Expression, "JOB.", "MY."), ", ", ",")
	f.installed[uuid] = &htcondor.StartupLimit{
		UUID: uuid, Tag: req.Tag, Name: req.Name, Expression: stored,
		RateCount: req.RateCount, RateWindow: req.RateWindow,
		Expiration: int(lease.Seconds()),
		ExpiresAt:  time.Now().Add(lease).Unix(),
	}
	return uuid, nil
}

func (f *fakeSchedd) Name() string { return "fake-schedd" }

func (f *fakeSchedd) QueryStartupLimits(_ context.Context, uuid, _ string) ([]*htcondor.StartupLimit, error) {
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	if uuid != "" {
		if l, ok := f.installed[uuid]; ok {
			return []*htcondor.StartupLimit{l}, nil
		}
		return nil, nil
	}
	out := make([]*htcondor.StartupLimit, 0, len(f.installed))
	for _, l := range f.installed {
		out = append(out, l)
	}
	return out, nil
}

func newTestLimitManager(t *testing.T, schedd scheddLimits) *limitManager {
	t.Helper()
	logger, err := htcondorlogging.New(&htcondorlogging.Config{})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	m := &limitManager{
		schedd:        schedd,
		logger:        logger,
		activeLimits:  map[string]*limitState{},
		daemonName:    "test-schedd",
		siteAttribute: "GLIDEIN_Site",
		cfg: limitConfig{
			interval:             defaultLimitInterval,
			expirationInactivity: limitExpirationInactivity,
			lease:                defaultLimitLease,
			ewmaAlpha:            ewmaAlpha,
			enabled:              true,
		},
	}
	return m
}

func testRule(rate int) ratelimit.Rule {
	return ratelimit.Rule{
		Name: "r", Origin: ratelimit.OriginStatic,
		User: "alice", Site: "UCSD",
		RateCount: rate, RateWindow: time.Minute,
	}
}

// TestLeaseIsSentInSeconds is the direct guard on the bug that started this:
// StartupLimitRequest.Expiration is seconds from now, and a Unix timestamp was
// being sent instead. The schedd clamps to STARTUP_LIMIT_MAX_EXPIRATION, so the
// mistake was invisible in production -- every limit silently came out at the
// schedd's maximum.
func TestLeaseIsSentInSeconds(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(f.pushes) != 1 {
		t.Fatalf("%d pushes, want 1", len(f.pushes))
	}

	got := f.pushes[0].Expiration
	if want := int(defaultLimitLease.Seconds()); got != want {
		t.Errorf("Expiration = %d, want %d (seconds from now, not a timestamp)", got, want)
	}
	// A timestamp would be ~1.8e9. Anything on that scale means the units are
	// wrong again, whatever the configured lease.
	if got > 86400 {
		t.Errorf("Expiration = %d looks like a Unix timestamp, not a duration", got)
	}
}

// TestUnchangedLimitIsNotRewritten: reconcile leaves an unchanged limit alone
// until its lease is due. Every write is a CREATE_STARTUP_LIMIT, and a schedd
// that refills the token bucket on update admits up to a further rate's worth
// of jobs per write.
func TestUnchangedLimitIsNotRewritten(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(5)

	for i := 0; i < 3; i++ {
		if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
	}
	if len(f.pushes) != 1 {
		t.Fatalf("%d pushes across 3 cycles of an unchanged rule, want 1 (the create)", len(f.pushes))
	}
	if f.pushes[0].UUID != "" {
		t.Errorf("first push carried UUID %q, want a create", f.pushes[0].UUID)
	}

	// Once the lease is due, reconcile renews the same limit.
	ageLimits(m, m.renewAfter())
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(f.pushes) != 2 {
		t.Fatalf("%d pushes after the lease came due, want 2", len(f.pushes))
	}
	if got := f.pushes[1].UUID; got != "uuid-1" {
		t.Errorf("renewal pushed UUID %q, want uuid-1", got)
	}
	if len(f.installed) != 1 {
		t.Errorf("%d limits installed, want 1", len(f.installed))
	}
}

// TestSmallDynamicChangeWaitsForTheRenewal: a rate change inside the dynamic
// deadband is not pushed on its own; the next renewal installs it.
func TestSmallDynamicChangeWaitsForTheRenewal(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(100)
	rule.Origin = ratelimit.OriginDynamic

	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	rule.RateCount = 110
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(f.pushes) != 1 {
		t.Fatalf("%d pushes for a 10%% dynamic change, want 1", len(f.pushes))
	}

	ageLimits(m, m.renewAfter())
	m.renewAll(context.Background())
	if len(f.pushes) != 2 {
		t.Fatalf("%d pushes after the renewal, want 2", len(f.pushes))
	}
	if got := f.pushes[1].RateCount; got != 110 {
		t.Errorf("renewal pushed rate %d, want the pending 110", got)
	}
}

// TestReleaseAllShortensEveryLease: a graceful shutdown rewrites each limit
// with a one-second lease, so a long lease does not keep a stopped daemon's
// limits in force.
func TestReleaseAllShortensEveryLease(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.cfg.lease = 6 * time.Hour
	a, b := testRule(5), testRule(7)
	b.Name, b.User = "r2", "bob"
	if err := m.reconcile(context.Background(), []ratelimit.Rule{a, b}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	before := len(f.pushes)
	m.releaseAll(context.Background())
	released := f.pushes[before:]
	if len(released) != 2 {
		t.Fatalf("%d releases, want 2", len(released))
	}
	for _, p := range released {
		if p.UUID == "" || p.Expiration != 1 {
			t.Errorf("release of %s: UUID %q Expiration %d, want the installed UUID and 1", p.Name, p.UUID, p.Expiration)
		}
	}
}

// TestShortGrantedLeaseIsRenewedInTime: pelican-man asks for a 6h lease but
// the schedd caps it at 30s. The limit must be renewed before the 30s run out,
// and the short grant reported once.
func TestShortGrantedLeaseIsRenewedInTime(t *testing.T) {
	logger, warnLines := fileLoggerLevel(t, "level=WARN")
	f := newFakeSchedd()
	f.maxExpiration = 30 * time.Second
	m := newTestLimitManager(t, f)
	m.logger = logger
	m.cfg.lease = 6 * time.Hour
	a, b := testRule(5), testRule(7)
	b.Name, b.User = "r2", "bob"
	rules := []ratelimit.Rule{a, b}

	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	created := len(f.pushes)

	ageLimits(m, 21*time.Second) // 9s left of the granted 30s
	m.renewAll(context.Background())
	if got := len(f.pushes) - created; got != 2 {
		t.Fatalf("%d renewals with 9s left of a 30s grant, want 2: renewal follows the requested 6h lease", got)
	}
	for _, p := range f.pushes[created:] {
		if p.UUID == "" {
			t.Errorf("renewal of %s created a new limit", p.Name)
		}
	}
	if n := warnLines("leases, requested 6h0m0s"); n != 1 {
		t.Errorf("%d warnings for the short grant across 4 writes, want 1", n)
	}
	// The schedd's whole-second ExpiresAt can make a 30s grant read as 29s.
	if got := m.renewalInterval(); got != renewalTick(30*time.Second) && got != renewalTick(29*time.Second) {
		t.Errorf("renewalInterval = %v, want %v (from the granted lease)", got, renewalTick(30*time.Second))
	}

	svc := &Service{limitMgr: m, scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}
	ad := staticAd(t, svc, "r")
	if w, _ := ad["StaticLimitLeaseWarning"].(string); !strings.Contains(w, "set STARTUP_LIMIT_MAX_EXPIRATION for the schedd") {
		t.Errorf("StaticLimitLeaseWarning = %q", w)
	}
	if g := ad["StaticLimitLeaseGranted"]; g != 30 && g != 29 {
		t.Errorf("StaticLimitLeaseGranted = %v, want 30", ad["StaticLimitLeaseGranted"])
	}
}

// ageLimits moves every tracked limit's last write, and the expiry the
// schedd granted it, d into the past: d passes.
func ageLimits(m *limitManager, d time.Duration) {
	for _, l := range m.activeLimits {
		l.lastUpdated = l.lastUpdated.Add(-d)
		if !l.grantedExpiry.IsZero() {
			l.grantedExpiry = l.grantedExpiry.Add(-d)
		}
	}
}

// TestLapsedLimitIsReinstalled covers recovery: if a limit disappears from the
// schedd -- its lease ran out while the daemon was wedged, or the schedd
// restarted -- the daemon has to put it back.
//
// reconcile queries the schedd before deciding what to push, so the limit is
// recreated in the same cycle that notices it is gone.
func TestLapsedLimitIsReinstalled(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(5)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// The limit vanishes from the schedd between cycles.
	f.installed = map[string]*htcondor.StartupLimit{}

	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile after lapse: %v", err)
	}
	if len(f.installed) != 1 {
		t.Fatalf("%d limits in the schedd after a lapse, want 1: enforcement did not recover", len(f.installed))
	}
}

// TestLimitForgottenWhenRenewalFails covers the case renewal cannot fix: the
// schedd is unreachable long enough for the lease to run out. The daemon must
// stop believing the limit exists, so that a later cycle installs a fresh one
// rather than renewing a UUID nothing is tracking.
//
// It only forgets on a *successful* query that comes back empty. A failed query
// says nothing about whether the limit is there, and forgetting on that could
// install a duplicate alongside a live limit.
func TestLimitForgottenWhenRenewalFails(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(5)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// The schedd stops accepting writes and loses the limit.
	f.pushErr = fmt.Errorf("schedd unreachable")
	f.installed = map[string]*htcondor.StartupLimit{}

	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile while unreachable: %v", err)
	}
	if len(m.activeLimits) != 0 {
		t.Fatalf("daemon still believes %d limits are installed after the schedd lost them", len(m.activeLimits))
	}

	// Once writes work again, the next cycle installs a fresh limit.
	f.pushErr = nil
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile after recovery: %v", err)
	}
	if len(f.installed) != 1 {
		t.Errorf("%d limits after recovery, want 1", len(f.installed))
	}
}

// TestLeaseNeverOutlivesTheRule keeps an expiring rule from being kept alive by
// the lease past its own deadline.
func TestLeaseNeverOutlivesTheRule(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)

	now := time.Now()
	rule := testRule(5)
	rule.ExpiresAt = now.Add(10 * time.Second) // shorter than the 60s lease

	if got, want := m.leaseFor(rule, now), 10*time.Second; got != want {
		t.Errorf("leaseFor = %v, want %v (capped by the rule's own expiry)", got, want)
	}

	rule.ExpiresAt = now.Add(time.Hour) // longer than the lease
	if got, want := m.leaseFor(rule, now), defaultLimitLease; got != want {
		t.Errorf("leaseFor = %v, want the configured lease %v", got, want)
	}

	// The schedd rejects a non-future expiration; the floor keeps a
	// nearly-expired rule from producing one.
	rule.ExpiresAt = now.Add(-time.Minute)
	if got := m.leaseFor(rule, now); got < time.Second {
		t.Errorf("leaseFor = %v, want at least 1s so the schedd accepts it", got)
	}
	_ = f
}

// TestRateChangeStillRewritesTheLimit checks that decoupling renewal from the
// change deadband did not stop rate changes from reaching the schedd.
func TestRateChangeStillRewritesTheLimit(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(50)}); err != nil {
		t.Fatalf("reconcile with new rate: %v", err)
	}

	last := f.pushes[len(f.pushes)-1]
	if last.RateCount != 50 {
		t.Errorf("last push RateCount = %d, want 50", last.RateCount)
	}
	if got := f.installed["uuid-1"].RateCount; got != 50 {
		t.Errorf("installed RateCount = %d, want 50", got)
	}
}

// TestConfiguredLeaseIsHonored makes the operator knob real.
func TestConfiguredLeaseIsHonored(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.cfg.lease = 5 * time.Second

	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.pushes[0].Expiration; got != 5 {
		t.Errorf("Expiration = %d, want 5", got)
	}
}

// TestRenewalIntervalLeavesRoomToFail: the timer checks at a twelfth of the
// lease and a limit is due at two thirds of it, so a failed renewal is retried
// about four times before the lease runs out.
func TestRenewalIntervalLeavesRoomToFail(t *testing.T) {
	m := newTestLimitManager(t, newFakeSchedd())

	m.cfg.lease = 60 * time.Second
	if got, want := m.renewalInterval(), 5*time.Second; got != want {
		t.Errorf("renewalInterval = %v, want %v", got, want)
	}
	if got, want := m.renewAfter(), 40*time.Second; got != want {
		t.Errorf("renewAfter = %v, want %v", got, want)
	}

	// An admin who raises STARTUP_LIMIT_MAX_EXPIRATION to 6h gets a renewal
	// every 4h.
	m.cfg.lease = 6 * time.Hour
	if got, want := m.renewAfter(), 4*time.Hour; got != want {
		t.Errorf("renewAfter = %v, want %v", got, want)
	}
	if got, want := m.renewalInterval(), 30*time.Minute; got != want {
		t.Errorf("renewalInterval = %v, want %v", got, want)
	}

	// A lease so short that a twelfth of it rounds toward zero still gets a
	// ticker that fires at a sane rate.
	m.cfg.lease = time.Second
	if got := m.renewalInterval(); got != minRenewalTick {
		t.Errorf("renewalInterval = %v, want %v", got, minRenewalTick)
	}
}

// TestRenewAllRefreshesWithoutReconsideringPolicy: renewal is a liveness
// signal. It must reach the schedd on its own, so that a limit survives however
// long it is between policy cycles, and only when the lease is due.
func TestRenewAllRefreshesWithoutReconsideringPolicy(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	pushesAfterReconcile := len(f.pushes)

	m.renewAll(context.Background())
	if got := len(f.pushes) - pushesAfterReconcile; got != 0 {
		t.Fatalf("%d pushes from a renewal of a fresh lease, want 0", got)
	}

	ageLimits(m, m.renewAfter())
	m.renewAll(context.Background())
	m.renewAll(context.Background())
	if got := len(f.pushes) - pushesAfterReconcile; got != 1 {
		t.Fatalf("%d pushes from 2 renewals of a due lease, want 1", got)
	}
	// Renewal extends what is there; it must not create a second limit.
	if len(f.installed) != 1 {
		t.Errorf("%d limits installed after renewals, want 1", len(f.installed))
	}
	last := f.pushes[len(f.pushes)-1]
	if last.UUID != "uuid-1" {
		t.Errorf("renewal pushed UUID %q, want uuid-1", last.UUID)
	}
	if want := int(defaultLimitLease.Seconds()); last.Expiration != want {
		t.Errorf("renewal Expiration = %d, want %d", last.Expiration, want)
	}
}

// TestAdoptedLimitIsRenewedBeforeItsScheddExpiry: an adopted limit's lease is
// what the schedd reports, not the time of adoption.
func TestAdoptedLimitIsRenewedBeforeItsScheddExpiry(t *testing.T) {
	f := newFakeSchedd()
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: testRule(5).LimitName(),
		Expression: testRule(5).ClassAdExpression("GLIDEIN_Site"),
		RateCount:  5, RateWindow: 60,
		ExpiresAt: time.Now().Add(30 * time.Second).Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(context.Background()); err != nil {
		t.Fatalf("adopt: %v", err)
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	m.renewAll(context.Background())
	if len(f.pushes) != 0 {
		t.Fatalf("%d pushes right after adoption, want 0", len(f.pushes))
	}
	ageLimits(m, 21*time.Second) // two thirds of the 30s left
	m.renewAll(context.Background())
	if len(f.pushes) != 1 || f.pushes[0].UUID != "old" {
		t.Fatalf("pushes = %d, want one renewal of the adopted limit 9s from expiry", len(f.pushes))
	}
	m.renewAll(context.Background())
	if len(f.pushes) != 1 {
		t.Errorf("%d pushes, want 1: the renewal resets the lease", len(f.pushes))
	}
}

// TestRenewAllSurvivesAFailedRenewal: a renewal that cannot reach the schedd is
// logged and dropped. The limit stays in activeLimits, because the next renewal
// is due well before the lease runs out and re-pushing the same UUID is what
// puts it back.
func TestRenewAllSurvivesAFailedRenewal(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	ageLimits(m, m.renewAfter())
	f.pushErr = fmt.Errorf("schedd unreachable")
	m.renewAll(context.Background()) // must not panic or wipe state
	if got := m.installedLimits()[0].err; !strings.Contains(got, "schedd unreachable") {
		t.Errorf("err = %q after a failed renewal, want the reason", got)
	}
	f.pushErr = nil
	pushes := len(f.pushes)
	m.renewAll(context.Background()) // still due
	if len(f.pushes) != pushes+1 {
		t.Errorf("failed renewal was not retried")
	}
	if got := m.installedLimits()[0].err; got != "" {
		t.Errorf("err = %q after a successful renewal, want empty", got)
	}

	if len(m.activeLimits) != 1 {
		t.Fatalf("%d tracked limits after a failed renewal, want 1", len(m.activeLimits))
	}
	if len(f.installed) != 1 {
		t.Errorf("%d limits in the schedd after recovery, want 1", len(f.installed))
	}
}

// TestRenewAllIsQuietWhenDisabled: against a schedd too old to support startup
// limits the manager disables itself, and the renewal timer keeps ticking
// regardless.
func TestRenewAllIsQuietWhenDisabled(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.cfg.enabled = false

	m.renewAll(context.Background())

	if len(f.pushes) != 0 {
		t.Errorf("%d pushes from a disabled manager, want 0", len(f.pushes))
	}
}

// TestDefaultsDoNotLapse is the regression test for the bug the dedicated
// renewal timer fixes.
//
// Renewal used to ride the advertise cycle, and the default advertise interval
// is exactly the default lease -- one minute. So at stock settings every limit
// reached its expiry at the same moment its renewal was due, lapsed, and was
// reinstalled on the next cycle, with a gap in between where nothing was
// throttled. Nothing errored; nothing logged; the daemon looked healthy.
//
// The renewal check must run well inside the lease, and it must not depend on
// either of the other intervals.
func TestDefaultsDoNotLapse(t *testing.T) {
	// The real defaults, loaded rather than restated, so this cannot pass
	// against numbers that have since moved.
	t.Setenv("CONDOR_CONFIG", "ONLY_ENV")
	condorCfg, err := condorconfig.New()
	if err != nil {
		t.Fatalf("condor config: %v", err)
	}
	cfg, err := config.LoadFrom(condorCfg)
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}

	s := &Service{
		pollInterval:       cfg.PollInterval,
		advertiseInterval:  cfg.AdvertiseInterval,
		limitLeaseDuration: cfg.LimitLease,
	}

	renew := s.renewalInterval()
	if renew*3 >= cfg.LimitLease {
		t.Fatalf("renewal check every %v against a %v lease: limits lapse between renewals", renew, cfg.LimitLease)
	}
	if renew >= s.advertiseInterval {
		t.Errorf("renewal interval %v is not shorter than the advertise interval %v; it is still coupled to the policy cycle",
			renew, s.advertiseInterval)
	}

	// Changing the intervals that have nothing to do with the lease must not
	// change how often the lease is renewed.
	s.advertiseInterval = 17 * time.Minute
	s.pollInterval = 11 * time.Minute
	if got := s.renewalInterval(); got != renew {
		t.Errorf("renewal interval moved to %v when the poll/advertise intervals changed; want %v", got, renew)
	}
}

// TestServiceAndManagerAgreeOnTheRenewalInterval: the ticker is created from
// the service's view of the lease before the limit manager exists, and the
// manager is what actually honors it. If the two ever disagree, the ticker
// fires at the wrong rate for the lease being installed.
func TestServiceAndManagerAgreeOnTheRenewalInterval(t *testing.T) {
	for _, lease := range []time.Duration{0, time.Second, 15 * time.Second, defaultLimitLease, 5 * time.Minute} {
		s := &Service{limitLeaseDuration: lease}
		m := newTestLimitManager(t, newFakeSchedd())
		m.cfg.lease = lease

		if got, want := s.renewalInterval(), m.renewalInterval(); got != want {
			t.Errorf("lease %v: service says %v, limit manager says %v", lease, got, want)
		}
	}
}

// TestNewServiceAlwaysHasAStateStore: a nil store makes saveState a silent
// no-op, and nothing notices until a restart comes up with no state -- no epoch
// cursors, no pairs, a fresh lookback window to re-read. NewService must
// therefore default to the file backend rather than waiting to be handed one.
func TestNewServiceAlwaysHasAStateStore(t *testing.T) {
	logger, err := htcondorlogging.New(&htcondorlogging.Config{})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	path := filepath.Join(t.TempDir(), "state.json")

	svc := NewService(nil, state.New(), path, time.Second, time.Second, time.Hour, time.Hour,
		nil, nil, "", nil, logger, "", "", "", true)

	st, desc := svc.StateStore()
	if st == nil {
		t.Fatal("NewService left the state store nil; every save would be a silent no-op")
	}
	if desc != "file "+path {
		t.Errorf("state store description = %q, want %q", desc, "file "+path)
	}

	// And it actually writes: a store that cannot save is no better than nil.
	svc.saveState()
	if _, err := os.Stat(path); err != nil {
		t.Errorf("state was not written to %s: %v", path, err)
	}
}

// TestInfoFileIsWrittenEvenWithNothingToSay: the info file is a local snapshot
// of what the daemon believes, and a freshly installed AP believes nothing until
// the first transfers land. An absent file cannot be told apart from a bad path
// or a daemon that never started, so "nothing" has to be written down.
func TestInfoFileIsWrittenEvenWithNothingToSay(t *testing.T) {
	logger, err := htcondorlogging.New(&htcondorlogging.Config{})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	dir := t.TempDir()
	infoPath := filepath.Join(dir, "pelican_info.json")

	svc := NewService(noAdsClient{}, state.New(), filepath.Join(dir, "state.json"),
		time.Second, time.Second, time.Hour, time.Hour,
		nil, nil, "", nil, logger, infoPath, "", "", true)

	svc.advertiseOnce()

	if _, err := os.Stat(infoPath); err != nil {
		t.Fatalf("no info file at %s with nothing to report: %v", infoPath, err)
	}
}

// noAdsClient is a pool with nothing in it: no history, no schedd. It stands in
// for a freshly installed access point, which is exactly when the info file was
// missing.
type noAdsClient struct{}

func (noAdsClient) FetchTransferEpochs(since state.EpochID, _ time.Time) ([]condor.TransferRecord, state.EpochID, error) {
	return nil, since, nil
}
func (noAdsClient) FetchJobEpochs(since state.EpochID, _ time.Time) ([]condor.JobEpochRecord, state.EpochID, error) {
	return nil, since, nil
}
func (noAdsClient) AdvertiseClassAds([]map[string]any) error { return nil }
func (noAdsClient) QueryJobs(context.Context, string, []string) ([]*classad.ClassAd, error) {
	return nil, nil
}
func (noAdsClient) LocateSchedd(context.Context) (*htcondor.Schedd, error) {
	return nil, fmt.Errorf("no schedd in this pool")
}

// TestStaticLimitsArePublished is the regression test for a limit that was
// enforced but invisible.
//
// PelicanLimit ads were built from observed transfer buckets, so a static rule
// produced an ad only once someone had already transferred something as that
// (user, site) -- and never at all for the common shape, a rule with a user and
// no site. The operator's own policy was the part missing from what the daemon
// published about limits.
func TestStaticLimitsArePublished(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	svc := &Service{limitMgr: m, scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}

	// The shape that was invisible: a user with no site, and no traffic seen.
	userOnly := ratelimit.Rule{
		Name: "bbockelm", Origin: ratelimit.OriginStatic,
		User: "bbockelm", RateCount: 1, RateWindow: time.Minute,
		Note: "ticket 4471",
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{userOnly}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	ads := svc.buildStaticLimitAds()
	if len(ads) != 1 {
		t.Fatalf("%d static limit ads, want 1", len(ads))
	}
	ad := ads[0]

	if got := ad["MyType"]; got != "PelicanLimit" {
		t.Errorf("MyType = %v", got)
	}
	if got := ad["Origin"]; got != string(ratelimit.OriginStatic) {
		t.Errorf("Origin = %v, want static -- a reader cannot otherwise tell operator policy from the control loop's own limits", got)
	}
	if got := ad["RuleName"]; got != "bbockelm" {
		t.Errorf("RuleName = %v", got)
	}
	if got := ad["User"]; got != "bbockelm" {
		t.Errorf("User = %v", got)
	}
	if got := ad["StaticRateLimit"]; got != 1 {
		t.Errorf("StaticRateLimit = %v, want 1", got)
	}
	if got := ad["StaticRateWindow"]; got != 60 {
		t.Errorf("StaticRateWindow = %v, want 60", got)
	}
	if got := ad["RuleNote"]; got != "ticket 4471" {
		t.Errorf("RuleNote = %v", got)
	}
}

// TestStaticAndDynamicLimitsAreDistinguishable: both kinds are PelicanLimit ads,
// so Origin has to separate them or a reader cannot tell what it is looking at.
func TestStaticAndDynamicLimitsAreDistinguishable(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	svc := &Service{limitMgr: m, scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}

	rules := []ratelimit.Rule{
		{Name: "operator_cap", Origin: ratelimit.OriginStatic, User: "alice", RateCount: 5, RateWindow: time.Minute},
		{Name: dynamicRuleName(UserSitePair{User: "bob", Site: "PSU"}), Origin: ratelimit.OriginDynamic,
			User: "bob", Site: "PSU", RateCount: 9, RateWindow: time.Minute},
	}
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	ads := svc.buildStaticLimitAds()
	if len(ads) != 1 {
		t.Fatalf("%d ads, want only the static one (the dynamic limit is reported on its pair ad)", len(ads))
	}
	if got := ads[0]["RuleName"]; got != "operator_cap" {
		t.Errorf("published %v, want the static rule", got)
	}
}

// TestStaticLimitIsPublishedAlongsideItsPairAd: a static rule whose (user,
// site) pair has an observation ad still gets its own ad. The observation ad
// carries none of the rule's attributes, so suppressing the static one hid its
// expression and warnings.
func TestStaticLimitIsPublishedAlongsideItsPairAd(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	svc := &Service{limitMgr: m, scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}

	rule := ratelimit.Rule{
		Name: "ligo_ucsd", Origin: ratelimit.OriginStatic,
		User: "ligo", Site: "UCSD", RateCount: 20, RateWindow: time.Minute,
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	svc.siteWarnings = map[string]string{"ligo_ucsd": "no machine ad has GLIDEIN_Site = \"UCSD\""}

	ads := svc.buildStaticLimitAds()
	if len(ads) != 1 {
		t.Fatalf("%d ads, want 1", len(ads))
	}
	if ads[0]["StaticLimitWarning"] == nil || ads[0]["StaticLimitExpression"] == "" {
		t.Errorf("ad lacks the warning or expression: %v", ads[0])
	}
	if ads[0]["StaticLimitActive"] != true {
		t.Errorf("StaticLimitActive = %v, want true", ads[0]["StaticLimitActive"])
	}
}

// TestStaticLimitAdsAreEmptyWithoutALimitManager guards the nil path: a schedd
// too old for startup limits disables the manager, and advertising must carry on.
func TestStaticLimitAdsAreEmptyWithoutALimitManager(t *testing.T) {
	svc := &Service{scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}
	if ads := svc.buildStaticLimitAds(); len(ads) != 0 {
		t.Errorf("%d ads with no limit manager, want 0", len(ads))
	}
}
