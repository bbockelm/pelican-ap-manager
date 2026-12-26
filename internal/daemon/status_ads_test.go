package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/hookapi"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
)

type oneJob map[sandboxcheck.JobID]hookapi.Job

func (j oneJob) Job(_ context.Context, id sandboxcheck.JobID) (hookapi.Job, bool, error) {
	job, ok := j[id]
	return job, ok, nil
}

// The PelicanShadowHook ad carries answers by status, the inputs and
// checksum outcomes, and the latency of recent answers.
func TestShadowHookAdReportsAnswersAndLatency(t *testing.T) {
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("/tmp", "hookad-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "h.sock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prep := hookapi.NewPreparer(ctx, hookapi.DefaultConfig(), sandboxcheck.NewProber("https://fed.invalid", nil), nil, nil, nil)
	jobs := oneJob{{Cluster: 1}: {ID: sandboxcheck.JobID{Cluster: 1}, Owner: me.Username}}
	lookup := func(_ context.Context, name string) (int, error) {
		if name == me.Username {
			return os.Getuid(), nil
		}
		return -1, errors.New("no such user")
	}
	served := make(chan error, 1)
	go func() { served <- hookapi.NewServer(prep, jobs, lookup, nil).Serve(ctx, sock) }()
	for i := 0; i < 200; i++ {
		if _, err := os.Stat(sock); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, cluster := range []int64{1, 2} {
		cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
		if _, err := shadowhook.Call(cctx, sock, shadowhook.Request{Cluster: cluster}); err != nil {
			t.Fatalf("call %d: %v", cluster, err)
		}
		ccancel()
	}

	svc := &Service{scheddName: "ap.example", adSequence: map[string]int{}, shadowHook: prep}
	ads := svc.buildShadowHookAds()
	if len(ads) != 1 {
		t.Fatalf("%d ads", len(ads))
	}
	ad := ads[0]
	want := map[string]any{
		"MyType":                         "PelicanShadowHook",
		"HookRequestsTotal":              int64(2),
		"HookAnswersOKTotal":             int64(1),
		"HookAnswersUnknownJobTotal":     int64(1),
		"HookAnswersPartialTotal":        int64(0),
		"HookAnswersFailedTotal":         int64(0),
		"HookAnswersDeniedTotal":         int64(0),
		"HookAnswersErrorTotal":          int64(0),
		"HookInputsTotal":                int64(0),
		"HookChecksumsReportedTotal":     int64(0),
		"HookChecksumLookupsFailedTotal": int64(0),
		"HookLatencySamples":             2,
	}
	for k, v := range want {
		if ad[k] != v {
			t.Errorf("%s = %#v, want %#v", k, ad[k], v)
		}
	}
	for _, k := range []string{"HookLatencyP50Seconds", "HookLatencyP90Seconds", "HookLatencyMaxSeconds"} {
		if v, ok := ad[k].(float64); !ok || v < 0 {
			t.Errorf("%s = %#v", k, ad[k])
		}
	}
	if at, ok := ad["HookLastAnswerTime"].(int64); !ok || time.Since(time.Unix(at, 0)) > time.Minute {
		t.Errorf("HookLastAnswerTime = %#v", ad["HookLastAnswerTime"])
	}

	cancel()
	if err := <-served; err != nil {
		t.Errorf("hook API server: %v", err)
	}
}

// Before any answer the ad has no latency or last-answer time.
func TestShadowHookAdBeforeAnyAnswer(t *testing.T) {
	prep := hookapi.NewPreparer(context.Background(), hookapi.DefaultConfig(), sandboxcheck.NewProber("https://fed.invalid", nil), nil, nil, nil)
	svc := &Service{scheddName: "ap.example", adSequence: map[string]int{}, shadowHook: prep}
	ad := svc.buildShadowHookAds()[0]
	for _, k := range []string{"HookLatencyP50Seconds", "HookLatencyP90Seconds", "HookLatencyMaxSeconds", "HookLastAnswerTime"} {
		if _, ok := ad[k]; ok {
			t.Errorf("%s set before any answer", k)
		}
	}
	if ad["HookLatencySamples"] != 0 {
		t.Errorf("HookLatencySamples = %#v", ad["HookLatencySamples"])
	}
}

// The PelicanManager ad names the version and each feature's mode.
func TestManagerAd(t *testing.T) {
	start := time.Unix(1700000000, 0)
	now := time.Unix(1700000600, 0)

	bare := &Service{scheddName: "ap.example", adSequence: map[string]int{}, startTime: start,
		advertiseInterval: time.Minute, pollInterval: 30 * time.Second}
	ad := bare.buildManagerAd(now)
	want := map[string]any{
		"MyType":                "PelicanManager",
		"Name":                  "pelican-man@ap_example",
		"ScheddName":            "ap.example",
		"DaemonStartTime":       start.Unix(),
		"LastAdvertiseTime":     now.Unix(),
		"AdvertiseInterval":     int64(60),
		"PollInterval":          int64(30),
		"PelicanManagerVersion": "",
		"RateLimitMode":         "enforcing",
		"SandboxValidationMode": "off",
		"ShadowHookMode":        "off",
	}
	for k, v := range want {
		if ad[k] != v {
			t.Errorf("default: %s = %#v, want %#v", k, ad[k], v)
		}
	}

	cfg := sandboxcheck.DefaultConfig()
	cfg.Mode = sandboxcheck.ModeEnforcing
	full := &Service{scheddName: "ap.example", adSequence: map[string]int{}, startTime: start, logger: testLogger(),
		advertiseInterval: time.Minute, pollInterval: 30 * time.Second,
		shadowHook: hookapi.NewPreparer(context.Background(), hookapi.DefaultConfig(), sandboxcheck.NewProber("https://fed.invalid", nil), nil, nil, nil)}
	full.SetVersion("1.2.3")
	full.SetEnforcement(ratelimit.ModeObserving)
	full.SetSandboxChecker(sandboxcheck.New(cfg, sandboxcheck.NewProber("https://fed.invalid", nil), nil, nil, nil), configForTest(cfg))
	ad = full.buildManagerAd(now)
	for k, v := range map[string]any{
		"PelicanManagerVersion": "1.2.3",
		"RateLimitMode":         "observing",
		"SandboxValidationMode": "enforcing",
		"ShadowHookMode":        "on",
	} {
		if ad[k] != v {
			t.Errorf("configured: %s = %#v, want %#v", k, ad[k], v)
		}
	}
}

// Hold records become nested ads on the PelicanSandboxValidation ad. A failed
// call carries its category as Failure.
func TestRecentHoldAds(t *testing.T) {
	at := time.Unix(1700000000, 0)
	got := recentHoldAds([]sandboxcheck.HoldRecord{
		{At: at, Jobs: []sandboxcheck.JobID{{Cluster: 5, Proc: 1}, {Cluster: 6}}, JobCount: 3, Held: 2, Reason: "pelican-man: gone"},
		{At: at, Jobs: []sandboxcheck.JobID{{Cluster: 7}}, JobCount: 1, Reason: "pelican-man: gone", Failure: sandboxcheck.HoldFailureDenied},
	})
	if len(got) != 2 {
		t.Fatalf("%d records", len(got))
	}
	want := map[string]any{"Time": at.Unix(), "Jobs": "5.1 6.0", "JobCount": 3, "Held": 2, "Reason": "pelican-man: gone"}
	for k, v := range want {
		if got[0][k] != v {
			t.Errorf("%s = %#v, want %#v", k, got[0][k], v)
		}
	}
	if _, ok := got[0]["Failure"]; ok {
		t.Error("Failure set on a successful hold")
	}
	if got[1]["Failure"] != sandboxcheck.HoldFailureDenied {
		t.Errorf("Failure = %#v", got[1]["Failure"])
	}
	for _, rec := range got {
		if _, ok := rec["Error"]; ok {
			t.Errorf("record carries Error: %#v", rec)
		}
	}
}

// ScheddHolder's errors wrap the sentinel for their category, so a failed
// hold is published by category rather than by what the schedd said.
func TestScheddHolderErrorCategories(t *testing.T) {
	_, err := ScheddHolder{Client: noAdsClient{}}.HoldJobs(context.Background(), "ClusterId == 1", "r")
	if got := sandboxcheck.HoldFailure(err); got != sandboxcheck.HoldFailureLocate {
		t.Errorf("locate failure: category %q (%v)", got, err)
	}

	refused := func(r htcondor.JobActionResults) error { return &htcondor.JobActionRefusedError{Results: &r} }
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"nothing matched", refused(htcondor.JobActionResults{}), sandboxcheck.HoldFailureNothingHeld},
		{"permission denied", refused(htcondor.JobActionResults{TotalJobs: 2, PermissionDenied: 2}), sandboxcheck.HoldFailureDenied},
		{"already held", refused(htcondor.JobActionResults{TotalJobs: 1, AlreadyDone: 1}), sandboxcheck.HoldFailureError},
		{"command denied", fmt.Errorf("act: %w", &security.AuthorizationError{ReturnCode: "DENIED", Peer: "<10.0.0.5:9618>"}), sandboxcheck.HoldFailureDenied},
		{"other", errors.New("connection reset by <10.0.0.5:9618>"), sandboxcheck.HoldFailureError},
	} {
		if got := sandboxcheck.HoldFailure(classifyHoldError(tc.err)); got != tc.want {
			t.Errorf("%s: category %q, want %q", tc.name, got, tc.want)
		}
	}
}
