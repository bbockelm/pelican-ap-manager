package daemon

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
)

// fakeCollector answers AnyStartdAd by evaluating the constraint against a
// fixed set of machine ads.
type fakeCollector struct {
	noAdsClient
	machines []string // ClassAd bodies, e.g. `GLIDEIN_ResourceName = "UCSD"`
	err      error
	queries  []string
}

func (f *fakeCollector) AnyStartdAd(_ context.Context, constraint string) (bool, error) {
	f.queries = append(f.queries, constraint)
	if f.err != nil {
		return false, f.err
	}
	for _, body := range f.machines {
		ad, err := classad.Parse("[" + body + "; m = " + constraint + "]")
		if err != nil {
			return false, err
		}
		if ok, _ := ad.EvaluateAttrBool("m"); ok {
			return true, nil
		}
	}
	return false, nil
}

func siteRules() []ratelimit.Rule {
	return []ratelimit.Rule{
		{Name: "ucsd", Origin: ratelimit.OriginStatic, Site: "UCSD", RateCount: 1},
		{Name: "ligo_ucsd", Origin: ratelimit.OriginStatic, User: "ligo", Site: "UCSD", RateCount: 1},
		{Name: "nowhere", Origin: ratelimit.OriginStatic, Site: "NOWHERE", RateCount: 1},
		{Name: "user_only", Origin: ratelimit.OriginStatic, User: "ligo", RateCount: 1},
		{Name: "any_site", Origin: ratelimit.OriginStatic, User: "ligo", Site: "*", RateCount: 1},
		{Name: "raw", Origin: ratelimit.OriginStatic, Site: "ignored", Expression: "true", RateCount: 1},
	}
}

func TestCheckSiteRulesUsesTheMachineAttribute(t *testing.T) {
	c := &fakeCollector{machines: []string{`GLIDEIN_ResourceName = "UCSD"`, `GLIDEIN_ResourceName = "PSU"`}}
	warnings, err := CheckSiteRules(context.Background(), c, "MachineAttrGLIDEIN_ResourceName0", siteRules())
	if err != nil {
		t.Fatalf("CheckSiteRules: %v", err)
	}
	want := map[string]string{"nowhere": `no machine ad has GLIDEIN_ResourceName = "NOWHERE"`}
	if len(warnings) != len(want) || warnings["nowhere"] != want["nowhere"] {
		t.Errorf("warnings = %v, want %v", warnings, want)
	}
	for _, q := range c.queries {
		if strings.Contains(q, "MachineAttr") {
			t.Errorf("query %q names the job-ad attribute; machine ads do not carry it", q)
		}
	}
	// One query per distinct site plus one for the attribute itself.
	if len(c.queries) != 3 {
		t.Errorf("%d collector queries (%v), want 3", len(c.queries), c.queries)
	}
}

func TestCheckSiteRulesAttributeUndefined(t *testing.T) {
	c := &fakeCollector{machines: []string{`GLIDEIN_Site = "UCSD"`}}
	warnings, err := CheckSiteRules(context.Background(), c, "MachineAttrGLIDEIN_ResourceName0", siteRules())
	if err != nil {
		t.Fatalf("CheckSiteRules: %v", err)
	}
	for _, name := range []string{"ucsd", "ligo_ucsd", "nowhere"} {
		if got, want := warnings[name], "no machine ad defines GLIDEIN_ResourceName"; got != want {
			t.Errorf("warning for %s = %q, want %q", name, got, want)
		}
	}
	for _, name := range []string{"user_only", "any_site", "raw"} {
		if w, ok := warnings[name]; ok {
			t.Errorf("rule %s has no site selector but got warning %q", name, w)
		}
	}
}

func TestCheckSiteRulesCollectorError(t *testing.T) {
	c := &fakeCollector{err: errors.New("connection refused")}
	if _, err := CheckSiteRules(context.Background(), c, "GLIDEIN_Site", siteRules()); err == nil {
		t.Error("CheckSiteRules hid a collector failure")
	}
}

// TestStaticLimitAdCarriesExpressionAndWarning: the static ad shows what the
// schedd evaluates and, when the collector says it cannot match, why.
func TestStaticLimitAdCarriesExpressionAndWarning(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.siteAttribute = "MachineAttrGLIDEIN_ResourceName0"
	c := &fakeCollector{machines: []string{`GLIDEIN_ResourceName = "UCSD"`}}
	svc := &Service{limitMgr: m, condor: c, siteAttribute: m.siteAttribute, logger: m.logger,
		scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}

	rules := []ratelimit.Rule{
		{Name: "ucsd", Origin: ratelimit.OriginStatic, Site: "UCSD", RateCount: 1, RateWindow: time.Minute},
		{Name: "nowhere", Origin: ratelimit.OriginStatic, Site: "NOWHERE", RateCount: 1, RateWindow: time.Minute},
	}
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	svc.checkSiteRules()

	byRule := map[string]map[string]any{}
	for _, ad := range svc.buildStaticLimitAds() {
		byRule[ad["RuleName"].(string)] = ad
	}
	if got, want := byRule["ucsd"]["StaticLimitExpression"], `(((TARGET.GLIDEIN_ResourceName == "UCSD") =?= true))`; got != want {
		t.Errorf("StaticLimitExpression = %v, want %v", got, want)
	}
	if w, ok := byRule["ucsd"]["StaticLimitWarning"]; ok {
		t.Errorf("rule ucsd matches a machine but carries warning %v", w)
	}
	if got, want := byRule["nowhere"]["StaticLimitWarning"], `no machine ad has GLIDEIN_ResourceName = "NOWHERE"`; got != want {
		t.Errorf("StaticLimitWarning = %v, want %v", got, want)
	}

	// Rate-limited: a second advertise cycle does not ask again.
	n := len(c.queries)
	svc.checkSiteRules()
	if len(c.queries) != n {
		t.Errorf("site check re-queried the collector within %s", siteCheckInterval)
	}
}

// TestSiteWarningLoggedOnChange: a site warning that holds across checks is
// logged once, and again only after it clears and returns.
func TestSiteWarningLoggedOnChange(t *testing.T) {
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	logger, count := fileLogger(t)
	m.logger = logger
	m.siteAttribute = "MachineAttrGLIDEIN_ResourceName0"
	c := &fakeCollector{machines: []string{`GLIDEIN_ResourceName = "UCSD"`}}
	svc := &Service{limitMgr: m, condor: c, siteAttribute: m.siteAttribute, logger: logger,
		scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}

	rules := []ratelimit.Rule{
		{Name: "nowhere", Origin: ratelimit.OriginStatic, Site: "NOWHERE", RateCount: 1, RateWindow: time.Minute},
	}
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	recheck := func() {
		svc.siteCheckedAt = time.Now().Add(-2 * siteCheckInterval)
		svc.checkSiteRules()
	}

	svc.checkSiteRules()
	recheck()
	recheck()
	if n := count("static rule nowhere"); n != 1 {
		t.Fatalf("unchanged warning logged %d times over three checks, want 1", n)
	}

	c.machines = append(c.machines, `GLIDEIN_ResourceName = "NOWHERE"`)
	recheck()
	c.machines = c.machines[:1]
	recheck()
	if n := count("static rule nowhere"); n != 2 {
		t.Errorf("warning that cleared and returned logged %d times in all, want 2", n)
	}
}
