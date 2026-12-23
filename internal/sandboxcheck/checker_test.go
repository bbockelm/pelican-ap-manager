package sandboxcheck

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeFed is a federation in one server: discovery, a director under
// /director, and an object server under /origin.
type fakeFed struct {
	srv *httptest.Server

	mu sync.Mutex
	// director decides the director's answer for an object path; nil means
	// "redirect to /origin<path> in namespace /ns, public".
	director func(w http.ResponseWriter, objPath string) bool
	// origin is the object server's status per object path (default 206).
	origin map[string]int
	// namespace headers sent with every redirect.
	nsHeader   string
	authHeader string
	genHeader  string
	// originDelay stalls object reads.
	originDelay time.Duration

	directorHits atomic.Int64
	originHits   atomic.Int64
	lastAuth     atomic.Value // string
}

func newFakeFed(t *testing.T) *fakeFed {
	t.Helper()
	f := &fakeFed{origin: map[string]int{}, nsHeader: "namespace=/ns, require-token=false"}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/pelican-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": f.srv.URL + "/director"})
	})
	mux.HandleFunc("/director/", func(w http.ResponseWriter, r *http.Request) {
		f.directorHits.Add(1)
		objPath := strings.TrimPrefix(r.URL.Path, "/director")
		f.mu.Lock()
		dir := f.director
		ns, auth, gen := f.nsHeader, f.authHeader, f.genHeader
		f.mu.Unlock()
		if dir != nil && dir(w, objPath) {
			return
		}
		w.Header().Set("X-Pelican-Namespace", ns)
		if auth != "" {
			w.Header().Set("X-Pelican-Authorization", auth)
		}
		if gen != "" {
			w.Header().Set("X-Pelican-Token-Generation", gen)
		}
		w.Header().Set("Location", f.srv.URL+"/origin"+objPath)
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/origin/", func(w http.ResponseWriter, r *http.Request) {
		f.originHits.Add(1)
		f.lastAuth.Store(r.Header.Get("Authorization"))
		objPath := strings.TrimPrefix(r.URL.Path, "/origin")
		f.mu.Lock()
		status, ok := f.origin[objPath]
		delay := f.originDelay
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if !ok {
			status = http.StatusPartialContent
		}
		w.WriteHeader(status)
		if status == http.StatusPartialContent {
			_, _ = w.Write([]byte("x"))
		}
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeFed) setOrigin(objPath string, status int) {
	f.mu.Lock()
	f.origin[objPath] = status
	f.mu.Unlock()
}

func (f *fakeFed) setDirector(fn func(w http.ResponseWriter, objPath string) bool) {
	f.mu.Lock()
	f.director = fn
	f.mu.Unlock()
}

func (f *fakeFed) protect(issuer, basePath string) {
	f.mu.Lock()
	f.nsHeader = "namespace=/ns, require-token=true"
	f.authHeader = "issuer=" + issuer
	if basePath != "" {
		f.genHeader = "issuer=" + issuer + ", max-scope-depth=4, strategy=OAuth2, base-path=" + basePath
	}
	f.mu.Unlock()
}

// fakeHolder records hold calls.
type fakeHolder struct {
	mu    sync.Mutex
	calls []holdCall
	err   error
}

type holdCall struct{ constraint, reason string }

func (h *fakeHolder) HoldJobs(_ context.Context, constraint, reason string) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, holdCall{constraint, reason})
	if h.err != nil {
		return 0, h.err
	}
	return strings.Count(constraint, "ClusterId"), nil
}

func (h *fakeHolder) Calls() []holdCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]holdCall(nil), h.calls...)
}

// captureLog collects log lines.
type captureLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *captureLog) Infof(format string, args ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, "INFO "+fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *captureLog) Debugf(format string, args ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, "DEBUG "+fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *captureLog) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

// staticCreds is a CredentialSource from a map owner -> service -> token.
type staticCreds map[string]map[string]string

func (s staticCreds) Credentials(owner string, services []string) ([]Credential, error) {
	var out []Credential
	for _, svc := range services {
		name := strings.ReplaceAll(svc, "*", "_")
		if tok, ok := s[owner][name]; ok {
			out = append(out, Credential{Service: name, Token: tok})
		}
	}
	return out, nil
}

// makeJWT builds an unsigned JWT with the given claims.
func makeJWT(t *testing.T, claims map[string]any) string {
	t.Helper()
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"ES256","typ":"JWT"}`))
	body, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	return hdr + "." + base64.RawURLEncoding.EncodeToString(body) + ".c2ln"
}

// testClock is a settable clock.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

var epoch = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

type harness struct {
	fed    *fakeFed
	holder *fakeHolder
	log    *captureLog
	clock  *testClock
	c      *Checker
}

func newHarness(t *testing.T, cfg Config, creds CredentialSource) *harness {
	t.Helper()
	h := &harness{fed: newFakeFed(t), holder: &fakeHolder{}, log: &captureLog{}, clock: &testClock{t: epoch}}
	prober := NewProber(h.fed.srv.URL)
	prober.Client.Timeout = 2 * time.Second
	h.c = New(cfg, prober, creds, h.holder, h.log)
	h.c.now = h.clock.Now
	return h
}

func testConfig(mode Mode) Config {
	cfg := DefaultConfig()
	cfg.Mode = mode
	cfg.RequestRate = 1000
	return cfg
}

func idleJob(cluster int64, qdate time.Time, inputs string) Job {
	return Job{ID: JobID{Cluster: cluster}, Status: 1, Owner: "alice", QDate: qdate, TransferInput: inputs}
}

func TestNotFoundHoldsOnlyJobsSubmittedBeforeTheObservation(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)

	before := idleJob(10, epoch.Add(-time.Hour), "osdf:///ns/missing")
	h.c.Cycle(context.Background(), []Job{before})

	v, ok := h.c.JobVerdict(before.ID)
	if !ok || v.Ready != NotReady || v.Inputs[0].State != StateNotFound {
		t.Fatalf("job submitted before the check: verdict %+v, want not-ready/not-found", v)
	}
	calls := h.holder.Calls()
	if len(calls) != 1 {
		t.Fatalf("hold calls = %d, want 1", len(calls))
	}
	if want := "JobStatus == 1 && ((ClusterId == 10 && ProcId == 0))"; calls[0].constraint != want {
		t.Errorf("constraint = %q, want %q", calls[0].constraint, want)
	}
	if !strings.HasPrefix(calls[0].reason, "pelican-man: input osdf:///ns/missing does not exist (checked 2026-12-23T12:00:00Z, job submitted 2026-12-23T11:00:00Z)") {
		t.Errorf("reason = %q", calls[0].reason)
	}

	// A job submitted after the observation may not be judged by it: it needs
	// a fresh check, and until one is made it is pending.
	h.clock.Advance(30 * time.Second)
	after := idleJob(11, epoch.Add(10*time.Second), "osdf:///ns/missing")
	probesBefore := h.fed.originHits.Load()
	// Exhaust the bucket so the fresh check cannot run this cycle.
	starved := testConfig(ModeEnforcing)
	starved.RequestRate = 0
	h.c.SetConfig(starved)
	for h.c.allow() {
	}
	h.c.Cycle(context.Background(), []Job{after})
	v, _ = h.c.JobVerdict(after.ID)
	if v.Ready == NotReady || v.Inputs[0].Holdable {
		t.Fatalf("job submitted after the cached not-found was judged by it: %+v", v)
	}
	if len(h.holder.Calls()) != 1 {
		t.Fatalf("a job submitted after the observation was held")
	}

	// With the rate restored the fresh check runs, at a time after the job's
	// submission, and now applies.
	h.c.SetConfig(testConfig(ModeEnforcing))
	h.c.Cycle(context.Background(), []Job{after})
	if h.fed.originHits.Load() == probesBefore {
		t.Fatal("no fresh object read for the job submitted after the cached observation")
	}
	v, _ = h.c.JobVerdict(after.ID)
	if v.Ready != NotReady {
		t.Fatalf("after a fresh not-found the job should be not-ready: %+v", v)
	}
	if n := len(h.holder.Calls()); n != 2 {
		t.Fatalf("hold calls = %d, want 2", n)
	}
}

func TestCachedNotFoundDoesNotApplyToLaterSubmissionsAfterObjectAppears(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/late", http.StatusNotFound)
	early := idleJob(1, epoch.Add(-time.Minute), "osdf:///ns/late")
	h.c.Cycle(context.Background(), []Job{early})

	// The object is uploaded, then a new job is submitted. The cache entry
	// says not-found, but it predates the job: a fresh check sees the object.
	h.fed.setOrigin("/ns/late", http.StatusPartialContent)
	h.clock.Advance(time.Minute)
	late := idleJob(2, epoch.Add(30*time.Second), "osdf:///ns/late")
	h.c.Cycle(context.Background(), []Job{late})
	v, _ := h.c.JobVerdict(late.ID)
	if v.Ready != Ready {
		t.Fatalf("late job verdict = %+v, want ready", v)
	}
	for _, call := range h.holder.Calls() {
		if strings.Contains(call.constraint, "ClusterId == 2 ") {
			t.Fatalf("late job was held: %+v", call)
		}
	}
}

func TestTransientFailuresNeverHold(t *testing.T) {
	cases := map[string]func(h *harness){
		"origin 500": func(h *harness) { h.fed.setOrigin("/ns/obj", http.StatusInternalServerError) },
		"origin 503": func(h *harness) { h.fed.setOrigin("/ns/obj", http.StatusServiceUnavailable) },
		"origin timeout": func(h *harness) {
			h.fed.mu.Lock()
			h.fed.originDelay = 3 * time.Second
			h.fed.mu.Unlock()
		},
		"director 500": func(h *harness) {
			h.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
				w.WriteHeader(http.StatusInternalServerError)
				return true
			})
		},
		"director 404 without an object verdict": func(h *harness) {
			h.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"status":"error","msg":"No sources found for the requested path: no origins found for the requested namespace '/ns'"}`))
				return true
			})
		},
		"director missing namespace header": func(h *harness) {
			h.fed.setDirector(func(w http.ResponseWriter, p string) bool {
				w.Header().Set("Location", h.fed.srv.URL+"/origin"+p)
				w.WriteHeader(http.StatusTemporaryRedirect)
				return true
			})
		},
		"origin redirects again": func(h *harness) { h.fed.setOrigin("/ns/obj", http.StatusFound) },
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testConfig(ModeEnforcing), nil)
			setup(h)
			job := idleJob(5, epoch.Add(-time.Hour), "osdf:///ns/obj")
			h.c.Cycle(context.Background(), []Job{job})
			v, _ := h.c.JobVerdict(job.ID)
			if v.Ready == NotReady || v.Inputs[0].Holdable {
				t.Fatalf("transient failure produced a hold verdict: %+v", v)
			}
			if v.Inputs[0].State != StateError {
				t.Errorf("state = %q, want %q", v.Inputs[0].State, StateError)
			}
			if calls := h.holder.Calls(); len(calls) != 0 {
				t.Fatalf("held on a transient failure: %+v", calls)
			}
			if h.c.Stats().TransientTotal == 0 {
				t.Error("transient failure not counted")
			}
		})
	}
}

func TestDirectorUnreachableNeverHolds(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.srv.Close()
	job := idleJob(5, epoch.Add(-time.Hour), "osdf:///ns/obj")
	h.c.Cycle(context.Background(), []Job{job})
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready == NotReady || v.Inputs[0].State != StateError {
		t.Fatalf("unreachable director: verdict %+v, want error", v)
	}
	if len(h.holder.Calls()) != 0 {
		t.Fatal("held with the director unreachable")
	}
}

func TestDirectorObjectNotFoundIsDefinitive(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"status":"error","msg":"No sources reported possession of the object: object /ns/gone could not be found: Are you sure it exists?: Request ID: x"}`))
		return true
	})
	job := idleJob(7, epoch.Add(-time.Hour), "osdf:///ns/gone")
	h.c.Cycle(context.Background(), []Job{job})
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready != NotReady || v.Inputs[0].State != StateNotFound {
		t.Fatalf("verdict %+v, want not-found", v)
	}
	if h.fed.originHits.Load() != 0 {
		t.Error("an object read was made after the director said not found")
	}
}

func TestObservingModeHoldsNothing(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/missing")
	h.c.Cycle(context.Background(), []Job{job})
	h.c.Cycle(context.Background(), []Job{job})
	if calls := h.holder.Calls(); len(calls) != 0 {
		t.Fatalf("observing mode called hold: %+v", calls)
	}
	st := h.c.Stats()
	if st.WouldHoldNotFound != 1 || st.HeldTotal != 0 {
		t.Errorf("stats = %+v, want one would-hold and none held", st)
	}
	if n := strings.Count(h.log.all(), "would hold job 3.0"); n != 1 {
		t.Errorf("would-hold logged %d times over two cycles, want once", n)
	}
}

func TestEnforcingHoldsByIDsWithCapAndDoesNotReHold(t *testing.T) {
	cfg := testConfig(ModeEnforcing)
	cfg.HoldLimit = 3
	h := newHarness(t, cfg, nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)

	var jobs []Job
	for i := int64(1); i <= 5; i++ {
		jobs = append(jobs, idleJob(100, epoch.Add(-time.Hour), "osdf:///ns/missing"))
		jobs[len(jobs)-1].ID.Proc = i - 1
	}
	// A running job and an already held job with the same input are not
	// touched.
	running := idleJob(200, epoch.Add(-time.Hour), "osdf:///ns/missing")
	running.Status = 2
	released := idleJob(201, epoch.Add(-time.Hour), "osdf:///ns/missing")
	released.LastHoldReason = "pelican-man: input osdf:///ns/missing does not exist (by user condor)"
	jobs = append(jobs, running, released)

	h.c.Cycle(context.Background(), jobs)
	calls := h.holder.Calls()
	if len(calls) != 1 {
		t.Fatalf("hold calls = %d, want 1 (one reason)", len(calls))
	}
	want := "JobStatus == 1 && ((ClusterId == 100 && ProcId == 0) || (ClusterId == 100 && ProcId == 1) || (ClusterId == 100 && ProcId == 2))"
	if calls[0].constraint != want {
		t.Errorf("constraint = %q\nwant %q", calls[0].constraint, want)
	}

	// Next cycle: the three held jobs are now held in the queue; the cap lets
	// the remaining two through, and nothing is held twice.
	for i := range jobs[:3] {
		jobs[i].Status = 5
	}
	h.c.Cycle(context.Background(), jobs)
	calls = h.holder.Calls()
	if len(calls) != 2 {
		t.Fatalf("hold calls = %d, want 2", len(calls))
	}
	if want := "JobStatus == 1 && ((ClusterId == 100 && ProcId == 3) || (ClusterId == 100 && ProcId == 4))"; calls[1].constraint != want {
		t.Errorf("second constraint = %q", calls[1].constraint)
	}
	// Even if the schedd still reports them idle, held jobs are not held again.
	h.c.Cycle(context.Background(), jobs)
	if n := len(h.holder.Calls()); n != 2 {
		t.Fatalf("re-held: %d calls", n)
	}
	if got := h.c.Stats().HeldTotal; got != 5 {
		t.Errorf("HeldTotal = %d, want 5", got)
	}
}

func TestSharedSandboxIsCheckedOnce(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	var jobs []Job
	for i := int64(0); i < 500; i++ {
		jobs = append(jobs, idleJob(i+1, epoch.Add(-time.Hour), "osdf:///ns/common.tar.gz, osdf:///ns/also"))
	}
	h.c.Cycle(context.Background(), jobs)
	if got := h.fed.directorHits.Load(); got != 2 {
		t.Errorf("director lookups = %d, want 2 (one per URL)", got)
	}
	if got := h.fed.originHits.Load(); got != 2 {
		t.Errorf("object reads = %d, want 2", got)
	}
	// A second cycle within the TTL makes no requests.
	h.clock.Advance(time.Minute)
	h.c.Cycle(context.Background(), jobs)
	if h.fed.directorHits.Load() != 2 || h.fed.originHits.Load() != 2 {
		t.Errorf("requests repeated within the TTL: director=%d origin=%d", h.fed.directorHits.Load(), h.fed.originHits.Load())
	}
	// After the TTL the checks are repeated, once.
	h.clock.Advance(15 * time.Minute)
	h.c.Cycle(context.Background(), jobs)
	if h.fed.directorHits.Load() != 4 || h.fed.originHits.Load() != 4 {
		t.Errorf("after TTL: director=%d origin=%d, want 4 each", h.fed.directorHits.Load(), h.fed.originHits.Load())
	}
	st := h.c.Stats()
	if st.JobsReady != 500 {
		t.Errorf("JobsReady = %d, want 500", st.JobsReady)
	}
}

func TestRateLimitDefersChecks(t *testing.T) {
	cfg := testConfig(ModeObserving)
	cfg.RequestRate = 0.1 // burst of one request
	h := newHarness(t, cfg, nil)
	var jobs []Job
	for i := int64(0); i < 5; i++ {
		jobs = append(jobs, idleJob(i+1, epoch.Add(-time.Hour), fmt.Sprintf("osdf:///ns/obj%d", i)))
	}
	h.c.Cycle(context.Background(), jobs)
	if got := h.fed.directorHits.Load() + h.fed.originHits.Load(); got != 1 {
		t.Errorf("requests = %d, want 1 (the burst)", got)
	}
	st := h.c.Stats()
	if st.RateLimitedTotal == 0 {
		t.Error("rate-limited checks not counted")
	}
	if st.InputStates[StatePending] < 4 {
		t.Errorf("pending inputs = %d, want >= 4", st.InputStates[StatePending])
	}
}

func TestProtectedNamespace(t *testing.T) {
	const issuer = "https://issuer.example/ns"
	future := float64(epoch.Add(time.Hour).Unix())
	past := float64(epoch.Add(-time.Hour).Unix())

	type tc struct {
		name      string
		claims    map[string]any
		probe     bool
		origin    int
		wantState State
		wantHold  bool
	}
	cases := []tc{
		{name: "covering scope, read ok", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": future}, probe: true, origin: 206, wantState: StateOK},
		{name: "covering scope, origin 403", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": future}, probe: true, origin: 403, wantState: StateDenied, wantHold: true},
		{name: "wrong issuer, probes off", claims: map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": future}, probe: false, wantState: StateDenied, wantHold: true},
		{name: "sibling scope, probes off", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/dat", "exp": future}, probe: false, wantState: StateDenied, wantHold: true},
		{name: "wrong scope but origin serves it", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/elsewhere", "exp": future}, probe: true, origin: 206, wantState: StateOK},
		{name: "expired covering token", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": past}, probe: true, origin: 403, wantState: StateUnknown},
		{name: "expired non-covering token", claims: map[string]any{"iss": issuer, "scope": "read:/elsewhere", "ver": "scitoken:2.0", "exp": past}, probe: true, wantState: StateDenied, wantHold: true},
		{name: "scitoken covering", claims: map[string]any{"iss": issuer, "ver": "scitoken:2.0", "scope": "read:/data/x", "exp": future}, probe: false, wantState: StateUnknown},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := testConfig(ModeEnforcing)
			cfg.Probe = c.probe
			creds := staticCreds{"alice": {"scitokens": makeJWT(t, c.claims)}}
			h := newHarness(t, cfg, creds)
			h.fed.protect(issuer, "")
			if c.origin != 0 {
				h.fed.setOrigin("/ns/data/x", c.origin)
			}
			job := idleJob(9, epoch.Add(-time.Hour), "osdf:///ns/data/x")
			job.OAuthServices = "scitokens"
			h.c.Cycle(context.Background(), []Job{job})
			v, _ := h.c.JobVerdict(job.ID)
			if v.Inputs[0].State != c.wantState || v.Inputs[0].Holdable != c.wantHold {
				t.Fatalf("verdict %+v, want state %s hold=%v", v.Inputs[0], c.wantState, c.wantHold)
			}
			if got := len(h.holder.Calls()) == 1; got != c.wantHold {
				t.Fatalf("held = %v, want %v", got, c.wantHold)
			}
			if c.wantHold && strings.Contains(h.holder.Calls()[0].reason, ".c2ln") {
				t.Fatal("hold reason contains token material")
			}
			if strings.Contains(h.log.all(), ".c2ln") {
				t.Fatal("log contains token material")
			}
			if c.probe && c.origin != 0 && c.wantState != StateUnknown {
				if auth, _ := h.fed.lastAuth.Load().(string); !strings.HasPrefix(auth, "Bearer ") {
					t.Errorf("probe sent Authorization %q, want a bearer token", auth)
				}
			}
		})
	}
}

func TestProtectedNamespaceWithoutCredentialIsUndecided(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), staticCreds{})
	h.fed.protect("https://issuer.example", "")
	job := idleJob(9, epoch.Add(-time.Hour), "osdf:///ns/data/x")
	job.OAuthServices = "scitokens"
	h.c.Cycle(context.Background(), []Job{job})
	v, _ := h.c.JobVerdict(job.ID)
	if v.Inputs[0].State != StateUnknown || v.Ready == NotReady {
		t.Fatalf("verdict %+v, want unknown", v)
	}
	if h.fed.originHits.Load() != 0 {
		t.Error("probed a protected object without a credential")
	}
}

func TestPublicNamespaceNeedsNoCredential(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	job := idleJob(9, epoch.Add(-time.Hour), "osdf:///ns/pub")
	h.c.Cycle(context.Background(), []Job{job})
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready != Ready {
		t.Fatalf("verdict %+v, want ready", v)
	}
	if auth, _ := h.fed.lastAuth.Load().(string); auth != "" {
		t.Errorf("public read sent Authorization %q", auth)
	}
	st, ok := h.c.URLVerdict("osdf://ns/pub")
	if !ok || st.State != StateOK {
		t.Errorf("URLVerdict = %+v, %v", st, ok)
	}
}

func TestNamedTokenSelectsCredential(t *testing.T) {
	const issuer = "https://issuer.example"
	good := makeJWT(t, map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/"})
	bad := makeJWT(t, map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/"})
	cfg := testConfig(ModeEnforcing)
	cfg.Probe = false
	h := newHarness(t, cfg, staticCreds{"alice": {"scitokens": good, "other_handle": bad}})
	h.fed.protect(issuer, "")

	unnamed := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/a")
	unnamed.OAuthServices = "scitokens other*handle"
	named := idleJob(2, epoch.Add(-time.Hour), "other_handle+osdf:///ns/a")
	named.OAuthServices = "scitokens other*handle"
	h.c.Cycle(context.Background(), []Job{unnamed, named})

	if v, _ := h.c.JobVerdict(unnamed.ID); v.Ready == NotReady {
		t.Errorf("unnamed URL: some credential covers it, verdict %+v", v)
	}
	if v, _ := h.c.JobVerdict(named.ID); v.Ready != NotReady {
		t.Errorf("named URL uses only the named credential, verdict %+v", v)
	}
}

func TestModeOffDoesNothing(t *testing.T) {
	h := newHarness(t, testConfig(ModeOff), nil)
	job := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/a")
	h.c.Cycle(context.Background(), []Job{job})
	if h.fed.directorHits.Load() != 0 {
		t.Fatal("mode off made requests")
	}
	if _, ok := h.c.JobVerdict(job.ID); ok {
		t.Fatal("mode off produced a verdict")
	}
}

func TestContainerImageIsChecked(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	h.fed.setOrigin("/ns/image.sif", http.StatusNotFound)
	job := idleJob(1, epoch.Add(-time.Hour), "")
	job.ContainerImage = "osdf:///ns/image.sif"
	h.c.Cycle(context.Background(), []Job{job})
	v, ok := h.c.JobVerdict(job.ID)
	if !ok || v.Ready != NotReady {
		t.Fatalf("container image verdict %+v, %v", v, ok)
	}
}
