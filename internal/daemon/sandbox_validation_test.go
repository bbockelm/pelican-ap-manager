package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/config"
	"github.com/bbockelm/pelican-ap-manager/internal/jobqueue"
	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
)

// fedServer is a public federation whose object server returns 404 for paths
// containing "missing".
func fedServer(t *testing.T) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/.well-known/pelican-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": srv.URL + "/director"})
		case strings.HasPrefix(r.URL.Path, "/director/api/v1.0/director/origin/"):
			origin := srv.URL + "/origin" + strings.TrimPrefix(r.URL.Path, "/director/api/v1.0/director/origin")
			w.Header().Set("X-Pelican-Namespace", "namespace=/ns, require-token=false")
			w.Header().Set("Link", "<"+origin+">; rel=\"duplicate\"; pri=1; depth=1")
			w.Header().Set("Location", origin+"?directread&skipstat")
			w.WriteHeader(http.StatusTemporaryRedirect)
		case strings.Contains(r.URL.Path, "missing"):
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("x"))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestSandboxValidationAds(t *testing.T) {
	srv := fedServer(t)
	cfg := sandboxcheck.DefaultConfig()
	cfg.RequestRate = 100
	cfg.ConfirmDelay = time.Second
	prober := sandboxcheck.NewProber(srv.URL, nil)
	prober.Client.Transport = srv.Client().Transport
	checker := sandboxcheck.New(cfg, prober, nil, nil, CheckerLogger{Log: testLogger()})

	qdate := time.Now().Add(-time.Hour).Unix()
	snapshot := map[jobqueue.Key]jobqueue.JobInfo{
		{ClusterID: 1, ProcID: 0}: {Owner: "alice", JobStatus: 1, QDate: qdate, TransferInput: "osdf:///ns/missing.tar, osdf:///ns/present"},
		{ClusterID: 2, ProcID: 0}: {Owner: "alice", JobStatus: 1, QDate: qdate, TransferInput: "osdf:///ns/present"},
		{ClusterID: 3, ProcID: 0}: {Owner: "alice", JobStatus: 2, QDate: qdate, TransferInput: "osdf:///ns/other"},
	}
	checker.Cycle(context.Background(), sandboxJobs(snapshot))
	// A not-found needs a second observation ConfirmDelay later.
	time.Sleep(1100 * time.Millisecond)
	checker.Cycle(context.Background(), sandboxJobs(snapshot))

	svc := &Service{logger: testLogger(), scheddName: "ap.example", adSequence: map[string]int{}}
	svc.SetSandboxChecker(checker, configForTest(cfg))

	ads := svc.buildSandboxValidationAds()
	if len(ads) != 1 {
		t.Fatalf("%d validation ads, want 1", len(ads))
	}
	ad := ads[0]
	want := map[string]any{
		"MyType":                      "PelicanSandboxValidation",
		"ValidationMode":              "observing",
		"ValidationJobsEvaluated":     2,
		"ValidationJobsReady":         1,
		"ValidationJobsNotReady":      1,
		"ValidationWouldHoldNotFound": 1,
		"ValidationInputsOK":          2,
		"ValidationInputsNotFound":    1,
		"ValidationHeldTotal":         int64(0),
		"ValidationProbesTotal":       int64(3),
		"ValidationConfirmDelay":      int64(1),
	}
	for k, v := range want {
		if ad[k] != v {
			t.Errorf("%s = %#v, want %#v", k, ad[k], v)
		}
	}

	// A sandbox's objects are recorded as /ns/obj for osdf:///ns/obj.
	sandbox := map[string]any{}
	sandboxValidationAttrs(sandbox, []string{"/ns/present", "/ns/missing.tar"}, checker.URLStates())
	if sandbox["ValidationState"] != "not-found" || sandbox["ValidationObjectsChecked"] != 2 {
		t.Errorf("sandbox attrs = %v", sandbox)
	}
	if msg, _ := sandbox["ValidationError"].(string); !strings.Contains(msg, "osdf:///ns/missing.tar") {
		t.Errorf("ValidationError = %q", msg)
	}
	if _, ok := sandbox["ValidationCheckedAt"]; !ok {
		t.Error("ValidationCheckedAt missing")
	}

	healthy := map[string]any{}
	sandboxValidationAttrs(healthy, []string{"/ns/present"}, checker.URLStates())
	if healthy["ValidationState"] != "ok" {
		t.Errorf("healthy sandbox attrs = %v", healthy)
	}
	if _, ok := healthy["ValidationError"]; ok {
		t.Error("ValidationError set on a healthy sandbox")
	}

	unrelated := map[string]any{}
	sandboxValidationAttrs(unrelated, []string{"/elsewhere/obj"}, checker.URLStates())
	if len(unrelated) != 0 {
		t.Errorf("unchecked sandbox got attributes: %v", unrelated)
	}
}

func configForTest(c sandboxcheck.Config) config.SandboxValidation {
	return config.SandboxValidation{Config: c, OSDFDiscoveryURL: "https://test", Federations: []string{"test"}}
}

func TestSandboxJobs(t *testing.T) {
	jobs := sandboxJobs(map[jobqueue.Key]jobqueue.JobInfo{
		{ClusterID: 4, ProcID: 2}: {Owner: "bob", JobStatus: 1, QDate: 1700000000, OAuthServicesNeeded: "scitokens", ContainerImage: "osdf:///ns/img.sif", LastHoldReason: "x"},
	})
	if len(jobs) != 1 {
		t.Fatalf("%d jobs", len(jobs))
	}
	j := jobs[0]
	if j.ID != (sandboxcheck.JobID{Cluster: 4, Proc: 2}) || j.QDate.Unix() != 1700000000 || j.OAuthServices != "scitokens" ||
		j.ContainerImage != "osdf:///ns/img.sif" || j.LastHoldReason != "x" || j.Owner != "bob" || j.Status != 1 {
		t.Errorf("job = %+v", j)
	}
}
