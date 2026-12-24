package statuspage

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// fakeSource answers with fixed ads, filtered by MyType the way the page's
// constraints select them, and records the constraints it was asked.
type fakeSource struct {
	mu          sync.Mutex
	ads         []*classad.ClassAd
	err         error
	constraints []string
}

func (f *fakeSource) Ads(_ context.Context, constraint string, _ []string) ([]*classad.ClassAd, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.constraints = append(f.constraints, constraint)
	if f.err != nil {
		return nil, f.err
	}
	var out []*classad.ClassAd
	for _, ad := range f.ads {
		t, _ := classad.GetAs[string](ad, "MyType")
		if strings.Contains(constraint, `MyType =?= "`+t+`"`) {
			out = append(out, ad)
		}
	}
	return out, nil
}

func mustAd(t *testing.T, attrs map[string]any) *classad.ClassAd {
	t.Helper()
	ad := classad.New()
	for k, v := range attrs {
		if err := ad.Set(k, v); err != nil {
			t.Fatalf("set %s: %v", k, err)
		}
	}
	// Round-trip through the text form, as ads arrive from a collector.
	parsed, err := classad.Parse(ad.String())
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return parsed
}

var testNow = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

const hostile = `<script>alert(1)</script>`

// sampleAds is one of every ad the page reads, as pelican-man publishes them.
// hostileText goes into every free-text attribute.
func sampleAds(t *testing.T, hostileText string) []*classad.ClassAd {
	t.Helper()
	at := func(d time.Duration) int64 { return testNow.Add(d).Unix() }
	return []*classad.ClassAd{
		mustAd(t, map[string]any{
			"MyType": "PelicanManager", "ScheddName": "ap1.example", "PelicanManagerVersion": "v1.4.0",
			"DaemonStartTime": at(-26 * time.Hour), "LastAdvertiseTime": at(-40 * time.Second), "AdvertiseInterval": 60,
			"RateLimitMode": "enforcing", "SandboxValidationMode": "enforcing", "ShadowHookMode": "on",
		}),
		mustAd(t, map[string]any{
			"MyType": "PelicanLimit", "ScheddName": "ap1.example", "Origin": "static",
			"RuleName": "ligo_ucsd" + hostileText, "User": "ligo", "Site": "UCSD", "RuleNote": "ticket 4471",
			"StaticRateLimit": 20, "StaticRateWindow": 60, "StaticLimitActive": true,
			"StaticLimitHitCount": 812, "StaticLimitJobsSkipped": 37, "StaticLimitLastHit": at(-3 * time.Minute),
			"RuleExpiresAt": at(72 * time.Hour), "StaticLimitLeaseGranted": 21600,
			"StaticLimitExpression": `Owner == "ligo" && TARGET.GLIDEIN_ResourceName == "UCSD"`,
		}),
		mustAd(t, map[string]any{
			"MyType": "PelicanLimit", "ScheddName": "ap1.example", "Origin": "static",
			"RuleName": "gpu_burst", "RuleExpression": `JOB.RequestGpus > 0` + hostileText,
			"StaticRateLimit": 2, "StaticRateWindow": 30, "StaticLimitActive": false,
			"StaticLimitError":        "CREATE_STARTUP_LIMIT refused: expression does not parse: JOB.RequestGpus > 0" + hostileText,
			"StaticLimitLeaseWarning": "schedd granted 5m0s leases, requested 6h0m0s",
		}),
		mustAd(t, map[string]any{
			"MyType": "PelicanLimit", "ScheddName": "ap1.example", "User": "alice", "Site": "Nebraska",
			"ControlRateLimit": 6, "ControlRateWindow": 60, "ControlLimitActive": true,
			"ControlLimitHitCount": 140, "ControlLimitJobsAllowed": 120, "ControlLimitJobsSkipped": 20,
			"SiteAttributeWarning": "no machine ad defines GLIDEIN_ResourceName",
		}),
		// Traffic only: no limit, not a row.
		mustAd(t, map[string]any{"MyType": "PelicanLimit", "ScheddName": "ap1.example", "User": "carol", "Site": "Wisconsin"}),
		mustAd(t, map[string]any{
			"MyType": "PelicanSandboxValidation", "ScheddName": "ap1.example", "ValidationMode": "enforcing",
			"ValidationLastCycle": at(-20 * time.Second), "ValidationRequestRate": 2.5,
			"ValidationJobsEvaluated": 431, "ValidationJobsReady": 402, "ValidationJobsNotReady": 9, "ValidationJobsUnknown": 20,
			"ValidationWouldHoldNotFound": 7, "ValidationWouldHoldDenied": 2,
			"ValidationInputsOK": 1210, "ValidationInputsNotFound": 7, "ValidationInputsDenied": 2,
			"ValidationInputsError": 3, "ValidationInputsPending": 11, "ValidationInputsUnknown": 40,
			"ValidationHeldTotal": int64(58), "ValidationHoldFailuresTotal": int64(1),
			"ValidationDirectorQueriesTotal": int64(5120), "ValidationProbesTotal": int64(4890),
			"ValidationRateLimitedTotal": int64(12), "ValidationTransientErrorsTotal": int64(30),
			"ValidationRecentHolds": []map[string]any{
				{"Time": at(-5 * time.Minute), "Jobs": "1234.0 1234.1", "JobCount": 2, "Held": 2,
					"Reason": "pelican-man: input osdf:///ospool/ap1/data/bob/run7.tar does not exist" + hostileText},
				{"Time": at(-2 * time.Hour), "Jobs": "990.0", "JobCount": 25, "Held": 0,
					"Reason": "pelican-man: credential cannot read osdf:///ligo/frames/H1.gwf", "Error": "schedd: hold failed: connection timed out" + hostileText},
			},
		}),
		mustAd(t, map[string]any{
			"MyType": "PelicanSandbox", "ScheddName": "ap1.example", "SandboxName": "/ospool/ap1/data/bob/run7" + hostileText,
			"ValidationState": "not-found", "ValidationObjectsChecked": 3, "ValidationCheckedAt": at(-2 * time.Minute),
			"ValidationError": "osdf:///ospool/ap1/data/bob/run7.tar: 404 from every origin" + hostileText,
		}),
		mustAd(t, map[string]any{
			"MyType": "PelicanSandbox", "ScheddName": "ap1.example", "SandboxName": "/chtc/shared/genomes/hg38",
			"ValidationState": "ok", "ValidationObjectsChecked": 12, "ValidationCheckedAt": at(-1 * time.Minute),
		}),
		mustAd(t, map[string]any{
			"MyType": "PelicanShadowHook", "ScheddName": "ap1.example", "HookRequestRate": 1.0, "HookTimeBudget": 60,
			"HookRequestsTotal": int64(2210), "HookAnswersOKTotal": int64(2101), "HookAnswersPartialTotal": int64(64),
			"HookAnswersFailedTotal": int64(3), "HookAnswersDeniedTotal": int64(0), "HookAnswersUnknownJobTotal": int64(40),
			"HookAnswersErrorTotal": int64(2), "HookInputsTotal": int64(5400), "HookChecksumsReportedTotal": int64(5010),
			"HookChecksumsObtainedTotal": int64(880), "HookChecksumLookupsFailedTotal": int64(21), "HookCacheMismatchesTotal": int64(3),
			"HookPrestagesStartedTotal": int64(1900), "HookPrestagesDoneTotal": int64(1822), "HookPrestagesSkippedTotal": int64(77),
			"HookLastAnswerTime": at(-4 * time.Second), "HookLatencySamples": 1000,
			"HookLatencyP50Seconds": 0.42, "HookLatencyP90Seconds": 3.1, "HookLatencyMaxSeconds": 41.7,
		}),
	}
}

func adminConfig(src AdSource) Config {
	return Config{
		Source:     src,
		ScheddName: "ap1.example",
		Identify:   func(*http.Request) (string, bool) { return "admin", true },
		SuperUsers: func() []string { return []string{"root", "admin"} },
		Now:        func() time.Time { return testNow },
	}
}

func get(t *testing.T, h http.Handler, path string) (*http.Response, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	resp := rec.Result()
	body, _ := io.ReadAll(resp.Body)
	return resp, string(body)
}

func TestPageRendersEverySection(t *testing.T) {
	src := &fakeSource{ads: sampleAds(t, "")}
	resp, body := get(t, New(adminConfig(src)), Path)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	for _, want := range []string{
		// health
		"v1.4.0", "40s ago", "mode-enforcing", ">on<",
		// rate limits: static, static with problems, dynamic; not the traffic-only ad
		"ligo_ucsd", "user=ligo site=UCSD", "20 per 1m0s", "6h0m0s", "812", "37",
		"gpu_burst", "expr=JOB.RequestGpus &gt; 0", "CREATE_STARTUP_LIMIT refused", "schedd granted 5m0s leases",
		"alice @ Nebraska", "120", "no machine ad defines GLIDEIN_ResourceName",
		// sandbox validation
		"Idle jobs with Pelican inputs", "431", "Would hold: object not found", "1234.0 1234.1",
		"990.0 and 24 more", "/chtc/shared/genomes/hg38", "state-not-found", "404 from every origin",
		// shadow hook
		"Answers by status", "unknown-job", "2101", "420 ms", "41.7 s", "Checksum lookups failed",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("page lacks %q", want)
		}
	}
	if strings.Contains(body, "carol") {
		t.Error("a traffic-only PelicanLimit ad became a rate-limit row")
	}
	for _, c := range src.constraints {
		if !strings.Contains(c, `ScheddName =?= "ap1.example"`) {
			t.Errorf("constraint %q does not select this schedd", c)
		}
	}
	if got := resp.Header.Get("Content-Security-Policy"); got != contentSecurityPolicy {
		t.Errorf("CSP %q", got)
	}
}

// Everything that comes from an ad is escaped, and the page runs no script
// but its own file.
func TestPageEscapesAdValues(t *testing.T) {
	src := &fakeSource{ads: sampleAds(t, hostile)}
	cfg := adminConfig(src)
	resp, body := get(t, New(cfg), Path)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if strings.Contains(body, hostile) {
		t.Fatal("an ad value reached the page unescaped")
	}
	if n := strings.Count(body, "&lt;script&gt;alert(1)&lt;/script&gt;"); n < 7 {
		t.Errorf("found the escaped value %d times; expected it in every free-text cell", n)
	}
	scripts := regexp.MustCompile(`<script[^>]*>`).FindAllString(body, -1)
	if len(scripts) != 1 || !strings.Contains(scripts[0], `src="/status/static/status.js"`) {
		t.Errorf("script tags %q; want only the page's own file", scripts)
	}
	if regexp.MustCompile(`(?i)\son[a-z]+\s*=|\sstyle\s*=`).MatchString(body) {
		t.Error("page carries an inline event handler or style attribute")
	}

	// A mode is used in a class attribute; one that tries to leave it stays inside.
	src.ads = []*classad.ClassAd{mustAd(t, map[string]any{
		"MyType": "PelicanManager", "ScheddName": "ap1.example", "RateLimitMode": `x" onmouseover="alert(1)`,
	})}
	_, body = get(t, New(cfg), Path)
	if strings.Contains(body, `onmouseover="alert(1)`) {
		t.Error("a mode broke out of its attribute")
	}
}

func TestEmptyStates(t *testing.T) {
	src := &fakeSource{}
	_, body := get(t, New(adminConfig(src)), Path)
	for _, want := range []string{
		"No pelican-man ad for this schedd.", "No rate limits.", "No sandbox validation ad.", "No shadow hook ad.",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("empty page lacks %q", want)
		}
	}

	src.ads = []*classad.ClassAd{mustAd(t, map[string]any{
		"MyType": "PelicanManager", "ScheddName": "ap1.example", "LastAdvertiseTime": testNow.Add(-time.Hour).Unix(),
		"AdvertiseInterval": 60, "RateLimitMode": "observing", "SandboxValidationMode": "off", "ShadowHookMode": "off",
	})}
	_, body = get(t, New(adminConfig(src)), Path)
	for _, want := range []string{"Sandbox validation is off.", "The shadow hook API is off.", "stale"} {
		if !strings.Contains(body, want) {
			t.Errorf("features-off page lacks %q", want)
		}
	}

	src.ads = []*classad.ClassAd{mustAd(t, map[string]any{
		"MyType": "PelicanSandboxValidation", "ScheddName": "ap1.example", "ValidationMode": "observing",
	})}
	_, body = get(t, New(adminConfig(src)), Path)
	if !strings.Contains(body, "observing mode holds no jobs") || !strings.Contains(body, "No sandboxes with validation results.") {
		t.Error("observing validation without data lacks its empty states")
	}
}

func TestQueryFailureIsShown(t *testing.T) {
	src := &fakeSource{err: errors.New("connection refused")}
	resp, body := get(t, New(adminConfig(src)), Path)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, "Collector query failed: connection refused") {
		t.Errorf("status %d; body lacks the failure", resp.StatusCode)
	}
}

func TestStaticFiles(t *testing.T) {
	h := New(adminConfig(&fakeSource{}))
	for path, ctype := range map[string]string{
		Path + "/static/status.js":  "javascript",
		Path + "/static/status.css": "text/css",
	} {
		resp, body := get(t, h, path)
		if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Header.Get("Content-Type"), ctype) || len(body) == 0 {
			t.Errorf("%s: status %d type %q", path, resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		if resp.Header.Get("Content-Security-Policy") == "" {
			t.Errorf("%s has no CSP", path)
		}
	}
	if resp, _ := get(t, h, Path+"/elsewhere"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown path: %d", resp.StatusCode)
	}
}

func TestAuthorization(t *testing.T) {
	cases := []struct {
		name     string
		identify Identifier
		want     int
	}{
		{"unauthenticated", func(*http.Request) (string, bool) { return "", false }, http.StatusUnauthorized},
		{"empty identity", func(*http.Request) (string, bool) { return "", true }, http.StatusUnauthorized},
		{"no identifier", nil, http.StatusUnauthorized},
		{"not a super user", func(*http.Request) (string, bool) { return "bob", true }, http.StatusForbidden},
		{"domain must match", func(*http.Request) (string, bool) { return "admin@elsewhere.org", true }, http.StatusForbidden},
		{"super user", func(*http.Request) (string, bool) { return "admin", true }, http.StatusOK},
		{"qualified super user", func(*http.Request) (string, bool) { return "admin@example.org", true }, http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := &fakeSource{ads: sampleAds(t, "")}
			cfg := adminConfig(src)
			cfg.Identify = tc.identify
			cfg.SuperUsers = func() []string { return qualify("root, admin", "example.org") }
			h := New(cfg)
			for _, path := range []string{Path, Path + "/static/status.js"} {
				resp, body := get(t, h, path)
				if resp.StatusCode != tc.want {
					t.Errorf("%s: status %d, want %d", path, resp.StatusCode, tc.want)
				}
				if tc.want != http.StatusOK && (strings.Contains(body, "ligo") || strings.Contains(body, "function")) {
					t.Errorf("%s: a refused request got content", path)
				}
			}
			if tc.want != http.StatusOK && len(src.constraints) != 0 {
				t.Error("a refused request queried the collector")
			}
		})
	}
}

func TestSuperUsersFromConfig(t *testing.T) {
	read := func(text string) []string {
		cfg, err := condorconfig.NewFromReaderWithOptions(strings.NewReader(text), condorconfig.ConfigOptions{Subsystem: "PELICAN_WEB"})
		if err != nil {
			t.Fatal(err)
		}
		return SuperUsers(cfg)
	}
	if got := strings.Join(read("UID_DOMAIN = example.org\n"), ","); got != "root,root@example.org,condor,condor@example.org" {
		t.Errorf("default: %s", got)
	}
	if got := strings.Join(read("QUEUE_SUPER_USERS = alice, bob@other.org\nUID_DOMAIN = example.org\n"), ","); got != "alice,alice@example.org,bob@other.org" {
		t.Errorf("configured: %s", got)
	}
	if got := strings.Join(read("QUEUE_SUPER_USERS = alice\nSCHEDD.QUEUE_SUPER_USERS = carol\nUID_DOMAIN = example.org\n"), ","); got != "carol,carol@example.org" {
		t.Errorf("schedd-scoped: %s", got)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	rec := httptest.NewRecorder()
	New(adminConfig(&fakeSource{})).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, Path, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d", rec.Code)
	}
}
