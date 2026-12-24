package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	"github.com/bbockelm/pelican-ap-manager/internal/state"
	"github.com/bbockelm/pelican-ap-manager/internal/store"
	htcondor "github.com/htcondor/golang-htcondor"
)

// --- Finding: a dropped rule whose limit is still throttling is never released.
//
// removeStale only releases an undesired limit that has not been hit for
// expirationInactivity (600s), and refreshLimitStats advances lastHit from the
// schedd's LastIgnored -- which advances precisely while the limit throttles.
// Meanwhile renewAll renews every tracked limit, desired or not, at the full
// lease. So an operator who deletes a static rule (or switches to observing)
// while it is throttling keeps the limit in force indefinitely.
func TestRegressionDroppedRuleThatIsThrottlingIsNeverReleased(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(1)

	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatal(err)
	}
	uuid := m.activeLimits[rule.LimitName()].uuid

	// The operator removes the rule. Simulate 30 minutes of advertise cycles
	// (60s) and renewal ticks (25s) while the schedd keeps reporting that the
	// limit is ignoring matches (it is still throttling).
	for minute := 0; minute < 30; minute++ {
		f.installed[uuid].LastIgnored = time.Now().Unix()
		ageLimits(m, 60*time.Second)
		for _, l := range m.activeLimits {
			l.lastHit = l.lastHit.Add(-60 * time.Second)
		}
		m.renewAll(context.Background())
		if err := m.reconcile(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
	}

	if _, still := m.activeLimits[rule.LimitName()]; still {
		last := f.pushes[len(f.pushes)-1]
		t.Errorf("30 min after the rule was dropped its limit is still tracked and was renewed "+
			"(last push UUID=%s Expiration=%ds; %d pushes total): never released while it throttles",
			last.UUID, last.Expiration, len(f.pushes))
	}
}

// Even when the dropped rule's limit is NOT being hit, renewAll renews it at
// the full lease during the 600s inactivity window, so "release when a rule is
// dropped" takes 10+ minutes, not one cycle.
func TestRegressionDroppedRuleIsRenewedAtFullLeaseBeforeRelease(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rule := testRule(1)
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatal(err)
	}
	// Rule dropped. One reconcile with the empty set, then the lease comes due.
	if err := m.reconcile(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	n := len(f.pushes)
	ageLimits(m, m.renewAfter())
	m.renewAll(context.Background())
	if len(f.pushes) > n {
		p := f.pushes[len(f.pushes)-1]
		t.Errorf("renewAll renewed the limit of a dropped rule with Expiration=%ds", p.Expiration)
	}
}

// --- Finding: a restart right after a graceful shutdown resurrects released
// limits for rules that no longer exist.
//
// releaseAll rewrites each limit with a 1s lease. The schedd only deletes
// expired limits from its table on a 60s timer, and QUERY_STARTUP_LIMITS does
// not filter expired ones, so a pelican-man that restarts within that minute
// adopts them; renewAll then finds their (past) grantedExpiry due and renews
// them at the full lease -- for a rule the operator removed before restarting.
func TestRegressionRestartResurrectsReleasedLimitOfDroppedRule(t *testing.T) {
	f := newFakeSchedd()
	gone := testRule(1)
	// What the schedd still lists ~10s after the old daemon's releaseAll.
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: gone.LimitName(),
		Expression: gone.ClassAdExpression("GLIDEIN_Site"),
		RateCount:  1, RateWindow: 60,
		ExpiresAt: time.Now().Add(-9 * time.Second).Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(context.Background()); err != nil {
		t.Fatal(err)
	}
	// First advertise: the rule is not in the new configuration.
	if err := m.reconcile(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	m.renewAll(context.Background())
	for _, p := range f.pushes {
		if p.UUID == "old" && p.Expiration > 1 {
			t.Errorf("released limit of a dropped rule re-installed with Expiration=%ds after restart", p.Expiration)
		}
	}
}

// --- Finding: every pelican-man restart rewrites (and so refills) every
// adopted limit on the first reconcile, because the schedd reports the
// expression rewritten (JOB->MY, =?= unparsed differently) and
// shouldUpdateLimit compares that text to the rule's generated expression.
func TestRegressionAdoptedLimitIsRewrittenOnFirstReconcile(t *testing.T) {
	f := newFakeSchedd()
	rule := testRule(5)
	// What QUERY_STARTUP_LIMITS returns: the schedd's ExprTreeToString of the
	// expression after RewriteAttrRefs(JOB->MY).
	schedd := strings.ReplaceAll(rule.ClassAdExpression("GLIDEIN_Site"), "JOB.", "MY.")
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: rule.LimitName(),
		Expression: schedd, RateCount: 5, RateWindow: 60,
		ExpiresAt: time.Now().Add(250 * time.Second).Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatal(err)
	}
	if len(f.pushes) != 0 {
		t.Errorf("%d pushes on the first reconcile after restart for an unchanged rule with 250s of lease left; "+
			"each refills the token bucket", len(f.pushes))
	}
}

// --- Steady-state pushes per limit per hour at the default
// 300s lease (each refills the bucket on current schedds).
func TestRegressionPushesPerHourAtDefaultLease(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	if err := m.reconcile(context.Background(), []ratelimit.Rule{testRule(5)}); err != nil {
		t.Fatal(err)
	}
	start := len(f.pushes)
	tick := renewalTick(m.cfg.lease)
	for elapsed := time.Duration(0); elapsed < time.Hour; elapsed += tick {
		ageLimits(m, tick)
		m.renewAll(context.Background())
	}
	got := len(f.pushes) - start
	t.Logf("lease=%s tick=%s renewals/hour/limit=%d", m.cfg.lease, tick, got)
	// One renewal per two thirds of the lease, plus the tick's granularity.
	if limit := int(time.Hour/m.renewAfter()) + 2; got > limit {
		t.Errorf("%d renewals in an hour at a %s lease, want at most %d", got, m.cfg.lease, limit)
	}
}

// --- Finding: StaticLimitActive stays true after the limit has lapsed in an
// unreachable schedd.
func TestRegressionActiveAfterLeaseLapsedWhileScheddUnreachable(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	svc := &Service{limitMgr: m, scheddName: "ap", startTime: time.Now(), adSequence: map[string]int{}}
	rules := []ratelimit.Rule{testRule(5)}
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatal(err)
	}
	// Schedd unreachable for longer than the lease; the limit is gone from it.
	f.queryErr = errors.New("connection refused")
	f.pushErr = errors.New("connection refused")
	f.installed = map[string]*htcondor.StartupLimit{}
	for i := 0; i < 10; i++ {
		ageLimits(m, 60*time.Second)
		m.renewAll(context.Background())
		if err := m.reconcile(context.Background(), rules); err != nil {
			t.Fatal(err)
		}
	}
	ad := staticAd(t, svc, "r")
	if ad["StaticLimitActive"] == true {
		t.Errorf("StaticLimitActive = true 10 min into a schedd outage, lease %s long (StaticLimitError=%v)",
			m.cfg.lease, ad["StaticLimitError"])
	}
}

// --- Finding (pre-existing, not in this diff): a dynamic rule, once
// persisted, is installed forever in enforcing mode, even after its pair has
// left RED. persistDynamicRules writes it to the store; nothing deletes it;
// updateScheddLimits feeds stored rules into Installable every cycle.
func TestRegressionStoredDynamicRuleOutlivesRed(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rs, err := store.OpenFileStore(filepath.Join(t.TempDir(), "rules.json"))
	if err != nil {
		t.Fatal(err)
	}
	logger := m.logger
	svc := &Service{
		limitMgr: m, rules: rs, mode: ratelimit.ModeEnforcing, state: state.New(),
		scheddName: "ap", startTime: time.Now(), adSequence: map[string]int{}, logger: logger,
	}
	// What persistDynamicRules wrote in a cycle when bob@PSU was RED.
	pair := UserSitePair{User: "bob", Site: "PSU"}
	dyn := ratelimit.Rule{Name: dynamicRuleName(pair), Origin: ratelimit.OriginDynamic,
		User: "bob", Site: "PSU", RateCount: 2, RateWindow: time.Minute, UpdatedAt: time.Now().Add(-24 * time.Hour)}
	if err := rs.PutRule(context.Background(), dyn); err != nil {
		t.Fatal(err)
	}
	// Now no pair is RED (empty state).
	svc.updateScheddLimits()
	if _, ok := m.activeLimits[dyn.LimitName()]; ok {
		t.Errorf("dynamic limit for %v installed although the pair is not RED (persisted rule from a day ago)", pair)
	}
}

// --- Finding: when the collector cannot be queried after a rule's site
// changes, the warning computed for the OLD site stays attached to the rule
// (keyed by rule name), and nothing on the ad says the check is stale.
func TestRegressionSiteWarningSurvivesSiteChangeWhenCollectorDown(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.siteAttribute = "MachineAttrGLIDEIN_ResourceName0"
	c := &fakeCollector{machines: []string{`GLIDEIN_ResourceName = "UCSD"`}}
	svc := &Service{limitMgr: m, condor: c, siteAttribute: m.siteAttribute, logger: m.logger,
		scheddName: "ap", startTime: time.Now(), adSequence: map[string]int{}}

	r := ratelimit.Rule{Name: "r", Origin: ratelimit.OriginStatic, Site: "NOWHERE", RateCount: 1, RateWindow: time.Minute}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{r}); err != nil {
		t.Fatal(err)
	}
	svc.checkSiteRules()

	// Operator fixes the site; the collector is down this cycle.
	r.Site = "UCSD"
	if err := m.reconcile(context.Background(), []ratelimit.Rule{r}); err != nil {
		t.Fatal(err)
	}
	c.err = errors.New("collector unreachable")
	svc.checkSiteRules()
	ad := staticAd(t, svc, "r")
	if w, ok := ad["StaticLimitWarning"].(string); ok && strings.Contains(w, "NOWHERE") {
		t.Errorf("rule now site=UCSD still carries %q", w)
	}
}

// --- Finding (pre-existing naming, amplified by this PR's reconcile): two
// rules whose LimitName collides (sanitizeLabel truncates to 40 chars and
// maps every non-alnum to '_'; dynamicRuleName truncates user and site to 20)
// share one schedd limit. Each reconcile rewrites it twice (two bucket
// refills per cycle) and only the last rule is in force.
func TestRegressionLimitNameCollision(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	a := ratelimit.Rule{Name: "ligo.ucsd", Origin: ratelimit.OriginStatic, User: "ligo", Site: "UCSD", RateCount: 1, RateWindow: time.Minute}
	b := ratelimit.Rule{Name: "ligo_ucsd", Origin: ratelimit.OriginStatic, User: "cms", Site: "UNL", RateCount: 50, RateWindow: time.Minute}
	if a.LimitName() != b.LimitName() {
		t.Skip("no collision")
	}
	for i := 0; i < 3; i++ {
		if err := m.reconcile(context.Background(), []ratelimit.Rule{a, b}); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.installed) != 2 {
		t.Errorf("rules %q and %q -> %d schedd limit(s), %d pushes in 3 cycles of an unchanged rule set",
			a.Name, b.Name, len(f.installed), len(f.pushes))
	}

	// Dynamic: same user, two sites sharing a long prefix.
	u := "osg_ligo_production_user"
	p1 := UserSitePair{User: u, Site: "SDSC-PRP-OSPool-Provisioner"}
	p2 := UserSitePair{User: u, Site: "SDSC-PRP-OSPool-Provisioner-2"}
	r1 := ratelimit.Rule{Name: dynamicRuleName(p1), Origin: ratelimit.OriginDynamic}
	r2 := ratelimit.Rule{Name: dynamicRuleName(p2), Origin: ratelimit.OriginDynamic}
	if r1.LimitName() == r2.LimitName() {
		t.Errorf("dynamic pairs %v and %v share limit name %s", p1, p2, r1.LimitName())
	}
}

// A limit installed under a name from before collision-free naming (or any
// name no wanted rule has) is released and the rule's limit is created under
// its current name.
func TestRegressionOldSchemeNameIsReleasedAndReinstalled(t *testing.T) {
	f := newFakeSchedd()
	rule := ratelimit.Rule{Name: "ligo/ucsd-1", Origin: ratelimit.OriginStatic, User: "ligo", RateCount: 5, RateWindow: time.Minute}
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: "pelican_static_ligo_ucsd_1",
		Expression: rule.ClassAdExpression("GLIDEIN_Site"), RateCount: 5, RateWindow: 60,
		ExpiresAt: time.Now().Add(200 * time.Second).Unix(),
	}
	f.installed["alien"] = &htcondor.StartupLimit{
		UUID: "alien", Tag: "test-schedd", Name: "something_else",
		Expression: "true", RateCount: 1, RateWindow: 60,
		ExpiresAt: time.Now().Add(200 * time.Second).Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatal(err)
	}
	released := map[string]bool{}
	created := false
	for _, p := range f.pushes {
		if p.Expiration == 1 {
			released[p.UUID] = true
		}
		if p.UUID == "" && p.Name == rule.LimitName() {
			created = true
		}
	}
	if !released["old"] || !released["alien"] {
		t.Errorf("released %v, want old and alien", released)
	}
	if !created {
		t.Errorf("no limit created under %s", rule.LimitName())
	}
}

// A stored dynamic rule whose pair left RED keeps its limit while the limit
// was recently active, and is deleted from the store once idle for the
// inactivity period.
func TestRegressionDynamicRuleRetiresAfterInactivity(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	rs, err := store.OpenFileStore(filepath.Join(t.TempDir(), "rules.json"))
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{
		limitMgr: m, rules: rs, mode: ratelimit.ModeEnforcing, state: state.New(),
		scheddName: "ap", startTime: time.Now(), adSequence: map[string]int{}, logger: m.logger,
	}
	pair := UserSitePair{User: "bob", Site: "PSU"}
	dyn := ratelimit.Rule{Name: dynamicRuleName(pair), Origin: ratelimit.OriginDynamic,
		User: "bob", Site: "PSU", RateCount: 2, RateWindow: time.Minute, UpdatedAt: time.Now().Add(-5 * time.Minute)}
	if err := rs.PutRule(context.Background(), dyn); err != nil {
		t.Fatal(err)
	}
	svc.updateScheddLimits()
	if _, ok := m.activeLimits[dyn.LimitName()]; !ok {
		t.Fatal("dynamic rule 5 minutes out of RED was dropped; it should outlive RED by the inactivity period")
	}

	// Idle past the inactivity period.
	m.activeLimits[dyn.LimitName()].lastHit = time.Now().Add(-limitExpirationInactivity - time.Second)
	dyn.UpdatedAt = time.Now().Add(-limitExpirationInactivity - time.Second)
	if err := rs.PutRule(context.Background(), dyn); err != nil {
		t.Fatal(err)
	}
	svc.updateScheddLimits()
	if _, ok := m.activeLimits[dyn.LimitName()]; ok {
		t.Error("dynamic limit still installed after the inactivity period")
	}
	rules, _ := rs.ListRules(context.Background())
	for _, r := range rules {
		if r.Name == dyn.Name {
			t.Error("retired dynamic rule is still in the store")
		}
	}
}

// When no machine ad defines the site attribute, the warning dynamic rules
// need is logged once and put on the pair ads.
func TestRegressionSiteAttributeWarningForDynamicRules(t *testing.T) {
	logger, errorLines := fileLogger(t)
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.logger = logger
	c := &fakeCollector{machines: []string{`GLIDEIN_Site = "UCSD"`}}
	svc := &Service{limitMgr: m, condor: c, siteAttribute: "MachineAttrGLIDEIN_ResourceName0", logger: logger,
		scheddName: "ap", startTime: time.Now(), adSequence: map[string]int{}}
	svc.checkSiteRules()
	svc.siteCheckedAt = time.Time{}
	svc.checkSiteRules()
	if want := "no machine ad defines GLIDEIN_ResourceName"; svc.siteAttrWarning != want {
		t.Errorf("siteAttrWarning = %q, want %q", svc.siteAttrWarning, want)
	}
	if n := errorLines("no machine ad defines GLIDEIN_ResourceName"); n != 1 {
		t.Errorf("%d error lines over two checks, want 1", n)
	}
}

// A rule whose site changed is marked unchecked until the collector answers.
func TestRegressionChangedSiteIsMarkedUnchecked(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	c := &fakeCollector{machines: []string{`GLIDEIN_Site = "UCSD"`}}
	svc := &Service{limitMgr: m, condor: c, siteAttribute: "GLIDEIN_Site", logger: m.logger,
		scheddName: "ap", startTime: time.Now(), adSequence: map[string]int{}}
	r := ratelimit.Rule{Name: "r", Origin: ratelimit.OriginStatic, Site: "UCSD", RateCount: 1, RateWindow: time.Minute}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{r}); err != nil {
		t.Fatal(err)
	}
	svc.checkSiteRules()
	if staticAd(t, svc, "r")["StaticLimitSiteChecked"] != true {
		t.Error("checked rule not marked checked")
	}
	r.Site = "PSU"
	if err := m.reconcile(context.Background(), []ratelimit.Rule{r}); err != nil {
		t.Fatal(err)
	}
	c.err = errors.New("collector down")
	svc.checkSiteRules()
	if staticAd(t, svc, "r")["StaticLimitSiteChecked"] != false {
		t.Error("rule with a changed site still marked checked while the collector is down")
	}
}

// An expired limit the schedd still lists (it reaps periodically) is not
// adopted: a wanted rule gets a fresh limit, and nothing is renewed on the
// expired entry's behalf.
func TestRegressionExpiredLimitIsNotAdopted(t *testing.T) {
	f := newFakeSchedd()
	rule := testRule(5)
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: rule.LimitName(),
		Expression: rule.ClassAdExpression("GLIDEIN_Site"), RateCount: 5, RateWindow: 60,
		ExpiresAt: time.Now().Add(-5 * time.Second).Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(m.activeLimits) != 0 {
		t.Fatalf("adopted %d expired limits, want 0", len(m.activeLimits))
	}
	if err := m.reconcile(context.Background(), []ratelimit.Rule{rule}); err != nil {
		t.Fatal(err)
	}
	for _, p := range f.pushes {
		if p.UUID == "old" {
			t.Errorf("expired limit renewed (Expiration=%d) instead of a fresh create", p.Expiration)
		}
	}
}

// An adopted limit is not renewed until a reconcile has matched it to a
// wanted rule.
func TestRegressionAdoptedLimitIsNotRenewedBeforeReconcile(t *testing.T) {
	f := newFakeSchedd()
	rule := testRule(5)
	f.installed["old"] = &htcondor.StartupLimit{
		UUID: "old", Tag: "test-schedd", Name: rule.LimitName(),
		Expression: rule.ClassAdExpression("GLIDEIN_Site"), RateCount: 5, RateWindow: 60,
		ExpiresAt: time.Now().Add(30 * time.Second).Unix(),
	}
	m := newTestLimitManager(t, f)
	if err := m.adopt(context.Background()); err != nil {
		t.Fatal(err)
	}
	ageLimits(m, 25*time.Second)
	m.renewAll(context.Background())
	if len(f.pushes) != 0 {
		t.Errorf("%d pushes for an adopted limit no reconcile has asked for", len(f.pushes))
	}
}
