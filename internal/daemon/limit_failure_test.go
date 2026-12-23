package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	"github.com/bbockelm/pelican-ap-manager/internal/state"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

// fileLogger logs to a file in a temp dir; the returned func counts the error
// lines containing a substring.
func fileLogger(t *testing.T) (*htcondorlogging.Logger, func(string) int) {
	t.Helper()
	return fileLoggerLevel(t, "level=ERROR")
}

// fileLoggerLevel is fileLogger counting lines that contain level instead.
func fileLoggerLevel(t *testing.T, level string) (*htcondorlogging.Logger, func(string) int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "log")
	logger, err := htcondorlogging.New(&htcondorlogging.Config{OutputPath: path, SkipGlobalInstall: true, DefaultLevel: htcondorlogging.VerbosityWarn})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	return logger, func(sub string) int {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read log: %v", err)
		}
		n := 0
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, level) && strings.Contains(line, sub) {
				n++
			}
		}
		return n
	}
}

func staticAd(t *testing.T, svc *Service, rule string) map[string]any {
	t.Helper()
	for _, ad := range svc.buildStaticLimitAds() {
		if ad["RuleName"] == rule {
			return ad
		}
	}
	t.Fatalf("no static ad for rule %s", rule)
	return nil
}

// TestRefusedLimitIsReportedOncePerReason: a schedd that refuses
// CREATE_STARTUP_LIMIT (not authorized, bad expression) is logged at error
// level once per distinct reason and shown on the rule's ad.
func TestRefusedLimitIsReportedOncePerReason(t *testing.T) {
	logger, errorLines := fileLogger(t)
	f := newFakeSchedd()
	m := newTestLimitManager(t, f)
	m.logger = logger
	svc := &Service{limitMgr: m, scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}
	rules := []ratelimit.Rule{testRule(5)}

	f.pushErr = errors.New("permission denied: CREATE_STARTUP_LIMIT requires ADMINISTRATOR")
	for i := 0; i < 3; i++ {
		if err := m.reconcile(context.Background(), rules); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	if n := errorLines("requires ADMINISTRATOR"); n != 1 {
		t.Errorf("%d error lines over 3 refused cycles, want 1", n)
	}
	ad := staticAd(t, svc, "r")
	if ad["StaticLimitActive"] != false {
		t.Errorf("StaticLimitActive = %v, want false", ad["StaticLimitActive"])
	}
	if e, _ := ad["StaticLimitError"].(string); !strings.Contains(e, "requires ADMINISTRATOR") {
		t.Errorf("StaticLimitError = %q, want the refusal", e)
	}
	if _, ok := ad["StaticLimitUUID"]; ok {
		t.Errorf("StaticLimitUUID set on a limit the schedd refused")
	}

	// A different reason is logged again.
	f.pushErr = errors.New("invalid expression")
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if n := errorLines("invalid expression"); n != 1 {
		t.Errorf("%d error lines for the new reason, want 1", n)
	}

	// Accepted: the ad turns active and the error goes away.
	f.pushErr = nil
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	ad = staticAd(t, svc, "r")
	if ad["StaticLimitActive"] != true {
		t.Errorf("StaticLimitActive = %v after the schedd accepted it, want true", ad["StaticLimitActive"])
	}
	if e, ok := ad["StaticLimitError"]; ok {
		t.Errorf("StaticLimitError = %v after the schedd accepted it", e)
	}
}

// TestUnreadableScheddMarksEveryRuleInactive: a schedd whose startup limits
// cannot be queried (too old for the command, not authorized) disables the
// manager; every rule is reported inactive with the reason, which is logged
// once, and the manager recovers when the schedd answers.
func TestUnreadableScheddMarksEveryRuleInactive(t *testing.T) {
	logger, errorLines := fileLogger(t)
	f := newFakeSchedd()
	f.queryErr = errors.New("unknown command 528")
	m := newLimitManager(f, "test-schedd", "GLIDEIN_Site", logger)
	svc := &Service{limitMgr: m, scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{}}
	rules := []ratelimit.Rule{testRule(5)}

	for i := 0; i < 3; i++ {
		if err := m.reconcile(context.Background(), rules); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	if n := errorLines("unknown command 528"); n != 1 {
		t.Errorf("%d error lines, want 1", n)
	}
	if len(f.pushes) != 0 {
		t.Errorf("%d pushes to a schedd whose limits cannot be read, want 0", len(f.pushes))
	}
	ad := staticAd(t, svc, "r")
	if ad["StaticLimitActive"] != false {
		t.Errorf("StaticLimitActive = %v, want false", ad["StaticLimitActive"])
	}
	if e, _ := ad["StaticLimitError"].(string); !strings.Contains(e, "unknown command 528") {
		t.Errorf("StaticLimitError = %q, want the query error", e)
	}

	f.queryErr = nil
	if err := m.reconcile(context.Background(), rules); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(f.installed) != 1 {
		t.Fatalf("%d limits after the schedd recovered, want 1", len(f.installed))
	}
	if ad := staticAd(t, svc, "r"); ad["StaticLimitActive"] != true {
		t.Errorf("StaticLimitActive = %v after recovery, want true", ad["StaticLimitActive"])
	}
}

// TestStaticAdsWithoutALimitManager: when no schedd can be reached at all, the
// static rules are still published, inactive, with the reason.
func TestStaticAdsWithoutALimitManager(t *testing.T) {
	svc := &Service{
		scheddName: "ap2101", startTime: time.Now(), adSequence: map[string]int{},
		limitInitErr:      "locate schedd: no schedd in this pool",
		uninstalledStatic: []ratelimit.Rule{testRule(5)},
	}
	ad := staticAd(t, svc, "r")
	if ad["StaticLimitActive"] != false {
		t.Errorf("StaticLimitActive = %v, want false", ad["StaticLimitActive"])
	}
	if ad["StaticLimitError"] != "locate schedd: no schedd in this pool" {
		t.Errorf("StaticLimitError = %v", ad["StaticLimitError"])
	}
}

// TestLimitManagerInitErrorIsLoggedOnce: a schedd that cannot be located is
// logged at error level once, not every advertise cycle.
func TestLimitManagerInitErrorIsLoggedOnce(t *testing.T) {
	logger, errorLines := fileLogger(t)
	dir := t.TempDir()
	svc := NewService(noAdsClient{}, state.New(), filepath.Join(dir, "state.json"),
		time.Second, time.Second, time.Hour, time.Hour,
		nil, nil, "", nil, logger, "", "", "", true)

	for i := 0; i < 3; i++ {
		svc.updateScheddLimits()
	}
	if n := errorLines("no schedd in this pool"); n != 1 {
		t.Errorf("%d error lines over 3 cycles, want 1", n)
	}
}
