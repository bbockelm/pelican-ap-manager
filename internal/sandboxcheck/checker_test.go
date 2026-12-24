package sandboxcheck

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeFed is a federation in one https server: discovery, a director under
// /director, origins under /origin and /originB, and a cache under /cache.
// The director's origin endpoint (/api/v1.0/director/origin<path>?directread)
// redirects to /origin and lists the origins in a Link header; any other
// director path redirects to the cache, which answers 404 for everything, as
// a cache holding a stale negative entry would.
type fakeFed struct {
	srv *httptest.Server

	mu sync.Mutex
	// director decides the director's answer for an object path; nil means
	// "redirect to /origin<path> in namespace /ns, public".
	director func(w http.ResponseWriter, objPath string) bool
	// origin is the origin's status per object path (default 206); an
	// "/originB" prefix addresses the second origin.
	origin map[string]int
	// originNames are the origins the director lists, in order.
	originNames []string
	// namespace headers sent with every redirect.
	nsHeader   string
	authHeader string
	genHeader  string
	// originDelay stalls object reads.
	originDelay time.Duration
	// originByAuth, when it answers, decides the origin's status from the
	// request's Authorization header; every header seen is kept in auths.
	originByAuth func(auth string) (int, bool)
	auths        map[string]int

	directorHits atomic.Int64
	originHits   atomic.Int64
	cacheHits    atomic.Int64
	lastAuth     atomic.Value // string
}

func newFakeFed(t *testing.T) *fakeFed {
	t.Helper()
	f := &fakeFed{origin: map[string]int{}, originNames: []string{"origin"}, nsHeader: "namespace=/ns, require-token=false"}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/pelican-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": f.srv.URL + "/director"})
	})
	mux.HandleFunc("/director/", func(w http.ResponseWriter, r *http.Request) {
		f.directorHits.Add(1)
		objPath, ok := strings.CutPrefix(r.URL.Path, "/director"+directorOriginPath)
		if !ok {
			// The object endpoint and the bare-path shortcut pick a cache.
			objPath = strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/director"), "/api/v1.0/director/object")
			w.Header().Set("X-Pelican-Namespace", "namespace=/ns, require-token=false")
			w.Header().Set("Location", f.srv.URL+"/cache"+objPath)
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		if !r.URL.Query().Has("directread") {
			// Without directread an origin that serves only caches could be
			// chosen; the checker must always ask for direct reads.
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		dir := f.director
		ns, auth, gen := f.nsHeader, f.authHeader, f.genHeader
		names := append([]string(nil), f.originNames...)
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
		var links []string
		for i, name := range names {
			links = append(links, fmt.Sprintf(`<%s/%s%s>; rel="duplicate"; pri=%d; depth=2`, f.srv.URL, name, objPath, i+1))
		}
		w.Header().Set("Link", strings.Join(links, ", "))
		w.Header().Set("Location", f.srv.URL+"/"+names[0]+objPath+"?"+r.URL.RawQuery)
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/cache/", func(w http.ResponseWriter, r *http.Request) {
		f.cacheHits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	})
	originHandler := func(w http.ResponseWriter, r *http.Request) {
		f.originHits.Add(1)
		f.lastAuth.Store(r.Header.Get("Authorization"))
		key := strings.TrimPrefix(r.URL.Path, "/origin")
		if strings.HasPrefix(r.URL.Path, "/originB/") {
			key = r.URL.Path
		}
		auth := r.Header.Get("Authorization")
		f.mu.Lock()
		status, ok := f.origin[key]
		delay := f.originDelay
		if f.originByAuth != nil {
			if st, decided := f.originByAuth(auth); decided {
				status, ok = st, true
			}
		}
		if f.auths == nil {
			f.auths = map[string]int{}
		}
		f.auths[auth]++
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
	}
	mux.HandleFunc("/origin/", originHandler)
	mux.HandleFunc("/originB/", originHandler)
	f.srv = httptest.NewTLSServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

// newTestProber returns a prober for fed that trusts its certificate.
func newTestProber(fed *fakeFed, federations []string) *Prober {
	p := NewProber(fed.srv.URL, federations)
	p.Client.Transport = fed.srv.Client().Transport
	p.Client.Timeout = 2 * time.Second
	return p
}

func (f *fakeFed) setOrigin(objPath string, status int) {
	f.mu.Lock()
	f.origin[objPath] = status
	f.mu.Unlock()
}

func (f *fakeFed) setOriginByAuth(fn func(auth string) (int, bool)) {
	f.mu.Lock()
	f.originByAuth = fn
	f.mu.Unlock()
}

// readsWith returns how many object reads presented auth.
func (f *fakeFed) readsWith(auth string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.auths[auth]
}

func (f *fakeFed) setOrigins(names ...string) {
	f.mu.Lock()
	f.originNames = names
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
	prober := newTestProber(h.fed, nil)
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

// confirm runs a cycle, waits out the confirmation delay, and runs another.
func (h *harness) confirm(jobs ...Job) {
	h.c.Cycle(context.Background(), jobs)
	h.clock.Advance(h.c.Config().ConfirmDelay)
	h.c.Cycle(context.Background(), jobs)
}

func heldIDs(calls []holdCall) string {
	var out []string
	for _, c := range calls {
		for _, part := range strings.Split(c.constraint, "(ClusterId == ")[1:] {
			id, _, _ := strings.Cut(part, " && ProcId == ")
			out = append(out, id)
		}
	}
	return strings.Join(out, ",")
}

const directorNotFoundBody = `{"status":"error","msg":"No sources reported possession of the object: object could not be found: no queried origins possess the object: Are you sure it exists?: Request ID: x"}`

func TestNotFoundNeedsTwoObservationsAfterSubmission(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	job := idleJob(10, epoch.Add(-time.Hour), "osdf:///ns/missing")

	h.c.Cycle(context.Background(), []Job{job})
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready == NotReady || v.Inputs[0].State != StatePending {
		t.Fatalf("after one observation: verdict %+v, want pending", v)
	}
	// Within the confirmation delay nothing is repeated and nothing held.
	reads := h.fed.originHits.Load()
	h.clock.Advance(time.Minute)
	h.c.Cycle(context.Background(), []Job{job})
	if h.fed.originHits.Load() != reads || len(h.holder.Calls()) != 0 {
		t.Fatalf("before the confirmation delay: reads %d -> %d, holds %d", reads, h.fed.originHits.Load(), len(h.holder.Calls()))
	}
	// At the delay a second read confirms it.
	h.clock.Advance(4 * time.Minute)
	h.c.Cycle(context.Background(), []Job{job})
	if h.fed.originHits.Load() != reads+1 {
		t.Fatalf("no confirming read")
	}
	calls := h.holder.Calls()
	if len(calls) != 1 {
		t.Fatalf("hold calls = %d, want 1", len(calls))
	}
	if want := `JobStatus == 1 && ((ClusterId == 10 && ProcId == 0 && Owner =?= "alice" && TransferInput =?= "osdf:///ns/missing" && (ContainerImage =?= undefined || ContainerImage =?= "")))`; calls[0].constraint != want {
		t.Errorf("constraint = %q\nwant %q", calls[0].constraint, want)
	}
	if want := "pelican-man: input osdf:///ns/missing does not exist (no origin had it at 2026-12-23T12:00:00Z or at 2026-12-23T12:05:00Z; job submitted 2026-12-23T11:00:00Z)"; calls[0].reason != want {
		t.Errorf("reason = %q\nwant %q", calls[0].reason, want)
	}
}

func TestLaterSubmissionNeedsItsOwnObservations(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	early := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/missing")
	h.confirm(early)
	if heldIDs(h.holder.Calls()) != "1" {
		t.Fatalf("early job not held: %+v", h.holder.Calls())
	}

	// A job submitted after both observations: they say nothing about it.
	h.clock.Advance(10 * time.Second)
	late := idleJob(2, h.clock.Now(), "osdf:///ns/missing")
	h.clock.Advance(10 * time.Second)
	h.c.Cycle(context.Background(), []Job{late})
	if v, _ := h.c.JobVerdict(late.ID); v.Ready == NotReady {
		t.Fatalf("late job judged by observations made before it: %+v", v)
	}
	h.clock.Advance(5 * time.Minute)
	h.c.Cycle(context.Background(), []Job{late})
	if heldIDs(h.holder.Calls()) != "1,2" {
		t.Fatalf("holds %q, want the late job held after its own two observations", heldIDs(h.holder.Calls()))
	}
}

func TestObjectAppearingBetweenObservationsIsNotHeld(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/late", http.StatusNotFound)
	job := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/late")
	h.c.Cycle(context.Background(), []Job{job})
	h.fed.setOrigin("/ns/late", http.StatusPartialContent)
	h.clock.Advance(5 * time.Minute)
	h.c.Cycle(context.Background(), []Job{job})
	if v, _ := h.c.JobVerdict(job.ID); v.Ready != Ready {
		t.Fatalf("verdict %+v, want ready", v)
	}
	// A later 404 starts a new streak; one observation is not enough.
	h.fed.setOrigin("/ns/late", http.StatusNotFound)
	h.clock.Advance(11 * time.Minute)
	h.c.Cycle(context.Background(), []Job{job})
	if len(h.holder.Calls()) != 0 {
		t.Fatal("held on observations separated by a success")
	}
}

// The director answers "No sources reported possession" from stat timeouts
// it does not count, from its per-origin negative cache, and when the object
// lives on an origin without direct reads. Here it keeps answering from a
// negative cache after the upload.
func TestDirectorNotFoundNeverHolds(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	var mu sync.Mutex
	uploaded := false
	var negSince time.Time
	h.fed.setDirector(func(w http.ResponseWriter, p string) bool {
		mu.Lock()
		defer mu.Unlock()
		now := h.clock.Now()
		cachedNeg := !negSince.IsZero() && now.Sub(negSince) < time.Minute
		if !uploaded || cachedNeg {
			if negSince.IsZero() || now.Sub(negSince) >= time.Minute {
				negSince = now
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(directorNotFoundBody))
			return true
		}
		return false
	})
	early := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/data.tgz")
	h.c.Cycle(context.Background(), []Job{early})
	h.clock.Advance(10 * time.Second)
	mu.Lock()
	uploaded = true
	mu.Unlock()
	h.clock.Advance(10 * time.Second)
	late := idleJob(2, h.clock.Now(), "osdf:///ns/data.tgz")
	h.clock.Advance(10 * time.Second)
	h.c.Cycle(context.Background(), []Job{early, late})
	h.clock.Advance(6 * time.Minute)
	h.c.Cycle(context.Background(), []Job{early, late})
	h.clock.Advance(11 * time.Minute)
	h.c.Cycle(context.Background(), []Job{early, late})
	if calls := h.holder.Calls(); len(calls) != 0 {
		t.Fatalf("held on the director's 404: %+v", calls)
	}

	h2 := newHarness(t, testConfig(ModeEnforcing), nil)
	h2.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(directorNotFoundBody))
		return true
	})
	job := idleJob(7, epoch.Add(-time.Hour), "osdf:///ns/gone")
	h2.confirm(job)
	v, _ := h2.c.JobVerdict(job.ID)
	if v.Ready == NotReady || v.Inputs[0].State != StateUnknown {
		t.Fatalf("verdict %+v, want unknown", v)
	}
	if len(h2.holder.Calls()) != 0 {
		t.Fatal("held on the director's 404")
	}
}

func TestDirectorLookupSkipsStat(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	var query atomic.Value
	prober := newTestProber(h.fed, nil)
	prober.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, directorOriginPath) {
			query.Store(r.URL.RawQuery)
		}
		return h.fed.srv.Client().Transport.RoundTrip(r)
	})
	h.c.SetSources(prober, nil)
	h.c.Cycle(context.Background(), []Job{idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/a")})
	q, _ := query.Load().(string)
	vals, _ := url.ParseQuery(q)
	if !vals.Has("directread") || !vals.Has("skipstat") {
		t.Errorf("director query %q, want directread and skipstat", q)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestEveryListedOriginMustReportNotFound(t *testing.T) {
	t.Run("second origin has it", func(t *testing.T) {
		h := newHarness(t, testConfig(ModeEnforcing), nil)
		h.fed.setOrigins("origin", "originB")
		h.fed.setOrigin("/ns/split/obj", http.StatusNotFound)
		job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/split/obj")
		h.confirm(job)
		if v, _ := h.c.JobVerdict(job.ID); v.Ready != Ready {
			t.Fatalf("verdict %+v, want ready", v)
		}
		if len(h.holder.Calls()) != 0 {
			t.Fatal("held although the second origin has the object")
		}
	})
	t.Run("both 404", func(t *testing.T) {
		h := newHarness(t, testConfig(ModeEnforcing), nil)
		h.fed.setOrigins("origin", "originB")
		h.fed.setOrigin("/ns/split/obj", http.StatusNotFound)
		h.fed.setOrigin("/originB/ns/split/obj", http.StatusNotFound)
		job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/split/obj")
		h.confirm(job)
		if heldIDs(h.holder.Calls()) != "3" {
			t.Fatalf("holds %+v, want job 3", h.holder.Calls())
		}
		if !strings.Contains(h.holder.Calls()[0].reason, "osdf:///ns/split/obj does not exist") {
			t.Errorf("reason = %q", h.holder.Calls()[0].reason)
		}
		if st := h.c.Stats(); st.ProbesTotal != 4 {
			t.Errorf("reads = %d, want 4 (two origins, two rounds)", st.ProbesTotal)
		}
	})
	t.Run("protected namespace, one of two origins 404", func(t *testing.T) {
		const issuer = "https://issuer.example/ns"
		tok := makeJWT(t, map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": float64(epoch.Add(time.Hour).Unix())})
		h := newHarness(t, testConfig(ModeEnforcing), staticCreds{"alice": {"scitokens": tok}})
		h.fed.protect(issuer, "")
		h.fed.setOrigins("origin", "originB")
		h.fed.setOrigin("/ns/split/obj", http.StatusNotFound)
		job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/split/obj")
		job.OAuthServices = "scitokens"
		h.confirm(job)
		if calls := h.holder.Calls(); len(calls) != 0 {
			t.Fatalf("held on one origin's 404: %q", calls[0].reason)
		}
	})
	for name, link := range map[string]string{
		"no Link header":               "",
		"Link at the director's limit": "LIMIT",
		"non-https origin in Link":     "<http://plain.example/ns/x>; pri=2",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testConfig(ModeEnforcing), nil)
			h.fed.setDirector(func(w http.ResponseWriter, p string) bool {
				w.Header().Set("X-Pelican-Namespace", "namespace=/ns, require-token=false")
				l := "<" + h.fed.srv.URL + "/origin" + p + ">; pri=1"
				switch link {
				case "LIMIT":
					// Unregistered paths on the fake answer 404 too.
					for i := 2; i <= maxOrigins; i++ {
						l += fmt.Sprintf(", <%s/c%d%s>; pri=%d", h.fed.srv.URL, i, p, i)
					}
				case "":
				default:
					l += ", " + link
				}
				if name == "no Link header" {
					l = ""
				}
				if l != "" {
					w.Header().Set("Link", l)
				}
				w.Header().Set("Location", h.fed.srv.URL+"/origin"+p+"?directread")
				w.WriteHeader(http.StatusTemporaryRedirect)
				return true
			})
			h.fed.setOrigin("/ns/x", http.StatusNotFound)
			job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/x")
			h.confirm(job)
			if v, _ := h.c.JobVerdict(job.ID); v.Ready == NotReady || v.Inputs[0].State != StateUnknown {
				t.Fatalf("verdict %+v, want unknown (origin list may be incomplete)", v)
			}
			if len(h.holder.Calls()) != 0 {
				t.Fatal("held with an incomplete origin list")
			}
		})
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
		"director 401": func(h *harness) {
			h.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
				w.WriteHeader(http.StatusUnauthorized)
				return true
			})
		},
		"director 403": func(h *harness) {
			h.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
				w.WriteHeader(http.StatusForbidden)
				return true
			})
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testConfig(ModeEnforcing), nil)
			setup(h)
			job := idleJob(5, epoch.Add(-time.Hour), "osdf:///ns/obj")
			h.confirm(job)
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

func TestTransientRoundBreaksTheStreak(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/obj", http.StatusNotFound)
	job := idleJob(5, epoch.Add(-time.Hour), "osdf:///ns/obj")
	h.c.Cycle(context.Background(), []Job{job})
	h.fed.setOrigin("/ns/obj", http.StatusServiceUnavailable)
	h.clock.Advance(5 * time.Minute)
	h.c.Cycle(context.Background(), []Job{job})
	h.fed.setOrigin("/ns/obj", http.StatusNotFound)
	h.clock.Advance(time.Minute)
	h.c.Cycle(context.Background(), []Job{job})
	if len(h.holder.Calls()) != 0 {
		t.Fatal("held on 404s separated by a failed read")
	}
}

func TestDirectorUnreachableNeverHolds(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.srv.Close()
	job := idleJob(5, epoch.Add(-time.Hour), "osdf:///ns/obj")
	h.confirm(job)
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready == NotReady || v.Inputs[0].State != StateError {
		t.Fatalf("unreachable director: verdict %+v, want error", v)
	}
	if len(h.holder.Calls()) != 0 {
		t.Fatal("held with the director unreachable")
	}
}

func TestObservingModeHoldsNothing(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/missing")
	h.confirm(job)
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
	// A running job and a released job with the same input are not touched.
	running := idleJob(200, epoch.Add(-time.Hour), "osdf:///ns/missing")
	running.Status = 2
	released := idleJob(201, epoch.Add(-time.Hour), "osdf:///ns/missing")
	released.LastHoldReason = "pelican-man: input osdf:///ns/missing does not exist (by user condor)"
	jobs = append(jobs, running, released)

	h.confirm(jobs...)
	calls := h.holder.Calls()
	if len(calls) != 1 {
		t.Fatalf("hold calls = %d, want 1 (one reason)", len(calls))
	}
	if got := heldIDs(calls); got != "100,100,100" || strings.Count(calls[0].constraint, "ProcId == ") != 3 ||
		!strings.Contains(calls[0].constraint, "ProcId == 2 &&") {
		t.Errorf("constraint = %q", calls[0].constraint)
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
	if c := calls[1].constraint; !strings.Contains(c, "ProcId == 3 &&") || !strings.Contains(c, "ProcId == 4 &&") || strings.Count(c, "ProcId == ") != 2 {
		t.Errorf("second constraint = %q", c)
	}
	// Even if the schedd still reports them idle, held jobs are not held again.
	h.c.Cycle(context.Background(), jobs)
	if n := len(h.holder.Calls()); n != 2 {
		t.Fatalf("re-held: %d calls", n)
	}
	if got := h.c.Stats().HeldTotal; got != 5 {
		t.Errorf("HeldTotal = %d, want 5", got)
	}

	// A job whose inputs were edited is evaluated afresh.
	jobs[3].TransferInput = "osdf:///ns/fixed"
	h.c.Cycle(context.Background(), jobs)
	if v, ok := h.c.JobVerdict(jobs[3].ID); !ok || v.Inputs[0].URL != "osdf:///ns/fixed" {
		t.Errorf("edited job not re-evaluated: %+v %v", v, ok)
	}
}

func TestSharedSandboxIsCheckedOnce(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), nil)
	var jobs []Job
	for i := int64(0); i < 500; i++ {
		jobs = append(jobs, idleJob(i+1, epoch.Add(-time.Hour), "osdf:///ns/common.tar.gz, stash:///ns/also"))
	}
	jobs = append(jobs, idleJob(501, epoch.Add(-time.Hour), "osdf://ns/common.tar.gz, osdf:///ns/also"))
	h.c.Cycle(context.Background(), jobs)
	if got := h.fed.directorHits.Load(); got != 2 {
		t.Errorf("director lookups = %d, want 2 (one per object)", got)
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
	if st.JobsReady != 501 {
		t.Errorf("JobsReady = %d, want 501", st.JobsReady)
	}
}

func TestRateLimitDefersChecks(t *testing.T) {
	cfg := testConfig(ModeObserving)
	cfg.RequestRate = 0.1 // burst: one full round of origins
	h := newHarness(t, cfg, nil)
	var jobs []Job
	for i := int64(0); i < 5; i++ {
		jobs = append(jobs, idleJob(i+1, epoch.Add(-time.Hour), fmt.Sprintf("osdf:///ns/obj%d", i)))
	}
	h.c.Cycle(context.Background(), jobs)
	if got := h.fed.directorHits.Load() + h.fed.originHits.Load(); got != int64(maxOrigins) {
		t.Errorf("requests = %d, want %d (the burst)", got, maxOrigins)
	}
	st := h.c.Stats()
	if st.RateLimitedTotal == 0 {
		t.Error("rate-limited checks not counted")
	}
	if st.InputStates[StatePending] < 4 {
		t.Errorf("pending inputs = %d, want >= 4", st.InputStates[StatePending])
	}
}

func TestZeroRateSendsNothing(t *testing.T) {
	cfg := testConfig(ModeEnforcing)
	cfg.RequestRate = 0
	h := newHarness(t, cfg, nil)
	job := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/a")
	h.c.Cycle(context.Background(), []Job{job})
	// Rebuilding the limiter must not hand out a fresh burst.
	cfg.RequestRate = 5
	h.c.SetConfig(cfg)
	cfg.RequestRate = 0
	h.c.SetConfig(cfg)
	h.c.Cycle(context.Background(), []Job{job})
	if n := h.fed.directorHits.Load() + h.fed.originHits.Load(); n != 0 {
		t.Fatalf("rate 0 sent %d request(s)", n)
	}
}

func TestProtectedNamespace(t *testing.T) {
	const issuer = "https://issuer.example/ns"
	future := float64(epoch.Add(time.Hour).Unix())
	past := float64(epoch.Add(-time.Hour).Unix())
	covering := map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": future}
	sibling := map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/dat", "exp": future}

	type tc struct {
		name      string
		claims    map[string]any
		probe     bool
		origin    int
		wantState State
		wantHold  bool
	}
	cases := []tc{
		{name: "covering scope, read ok", claims: covering, probe: true, origin: 206, wantState: StateOK},
		{name: "covering scope, origin 404", claims: covering, probe: true, origin: 404, wantState: StateNotFound, wantHold: true},
		{name: "covering scope, origin 403", claims: covering, probe: true, origin: 403, wantState: StateUnknown},
		{name: "covering scope, origin 401", claims: covering, probe: true, origin: 401, wantState: StateUnknown},
		{name: "sibling scope, origin 403", claims: sibling, probe: true, origin: 403, wantState: StateDenied, wantHold: true},
		{name: "sibling scope, origin 404", claims: sibling, probe: true, origin: 404, wantState: StateUnknown},
		{name: "wrong issuer, origin 403", claims: map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": future}, probe: true, origin: 403, wantState: StateDenied, wantHold: true},
		{name: "wrong issuer, probes off", claims: map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": future}, probe: false, wantState: StateUnknown},
		{name: "sibling scope, probes off", claims: sibling, probe: false, wantState: StateUnknown},
		{name: "wrong scope but origin serves it", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/elsewhere", "exp": future}, probe: true, origin: 206, wantState: StateOK},
		{name: "expired covering token", claims: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": past}, probe: true, origin: 403, wantState: StateUnknown},
		{name: "expired non-covering token", claims: map[string]any{"iss": issuer, "scope": "read:/elsewhere", "ver": "scitoken:2.0", "exp": past}, probe: true, origin: 403, wantState: StateUnknown},
		{name: "scitoken covering, probes off", claims: map[string]any{"iss": issuer, "ver": "scitoken:2.0", "scope": "read:/data/x", "exp": future}, probe: false, wantState: StateUnknown},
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
			h.confirm(job)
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
			if c.probe && c.origin != 0 && h.fed.originHits.Load() > 0 {
				if auth, _ := h.fed.lastAuth.Load().(string); !strings.HasPrefix(auth, "Bearer ") {
					t.Errorf("read sent Authorization %q, want a bearer token", auth)
				}
			}
		})
	}
}

// An issuer's base path may differ from the namespace (issuer base /chtc,
// namespace /chtc/staging, scope storage.read:/staging/alice); the director
// does not always send it, and the origin accepts the token.
func TestClaimsAloneNeverHold(t *testing.T) {
	const issuer = "https://issuer.example/chtc"
	run := func(t *testing.T, probe bool, exp time.Time) {
		cfg := testConfig(ModeEnforcing)
		cfg.Probe = probe
		tok := makeJWT(t, map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/staging/alice", "exp": float64(exp.Unix())})
		h := newHarness(t, cfg, staticCreds{"alice": {"scitokens": tok}})
		h.fed.setDirector(func(w http.ResponseWriter, p string) bool {
			w.Header().Set("X-Pelican-Namespace", "namespace=/chtc/staging, require-token=true")
			w.Header().Set("X-Pelican-Authorization", "issuer="+issuer)
			w.Header().Set("Link", "<"+h.fed.srv.URL+"/origin"+p+">; pri=1")
			w.Header().Set("Location", h.fed.srv.URL+"/origin"+p+"?directread")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return true
		})
		job := idleJob(5, epoch.Add(-time.Hour), "osdf:///chtc/staging/alice/in.dat")
		job.OAuthServices = "scitokens"
		h.confirm(job)
		if calls := h.holder.Calls(); len(calls) != 0 {
			t.Fatalf("held on claims alone (the origin would accept the token): %q", calls[0].reason)
		}
	}
	t.Run("probes off", func(t *testing.T) { run(t, false, epoch.Add(time.Hour)) })
	t.Run("probes on, token expiring", func(t *testing.T) { run(t, true, epoch.Add(30*time.Second)) })

	t.Run("issuer not listed by the director, token expiring", func(t *testing.T) {
		tok := makeJWT(t, map[string]any{"iss": "https://second-issuer.example", "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": float64(epoch.Add(10 * time.Second).Unix())})
		h := newHarness(t, testConfig(ModeEnforcing), staticCreds{"alice": {"scitokens": tok}})
		h.fed.protect("https://issuer.example/ns", "")
		job := idleJob(6, epoch.Add(-time.Hour), "osdf:///ns/obj")
		job.OAuthServices = "scitokens"
		h.confirm(job)
		if calls := h.holder.Calls(); len(calls) != 0 {
			t.Fatalf("held on claims alone: %q", calls[0].reason)
		}
	})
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
	st, ok := h.c.URLVerdict("stash://ns/pub")
	if !ok || st.State != StateOK {
		t.Errorf("URLVerdict = %+v, %v", st, ok)
	}
}

// A denial is held only when it speaks for the credential the plugin presents:
// one credential and no credential named in the URL. The plugin looks for a
// named credential without the .use suffix and otherwise walks the others,
// and with several credentials picks by its own acceptability test.
func TestDenialNeedsTheCredentialThePluginPresents(t *testing.T) {
	const issuer = "https://issuer.example"
	bad := makeJWT(t, map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/"})
	bad2 := makeJWT(t, map[string]any{"iss": "https://third.example", "wlcg.ver": "1.0", "scope": "storage.read:/"})
	h := newHarness(t, testConfig(ModeEnforcing), staticCreds{
		"alice": {"scitokens": bad, "other_handle": bad2},
		"bob":   {"scitokens": bad},
	})
	h.fed.protect(issuer, "")
	h.fed.setOrigin("/ns/a", http.StatusForbidden)

	two := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/a")
	two.OAuthServices = "scitokens other*handle"
	named := idleJob(2, epoch.Add(-time.Hour), "scitokens+osdf:///ns/a")
	named.Owner, named.OAuthServices = "bob", "scitokens"
	one := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/a")
	one.Owner, one.OAuthServices = "bob", "scitokens"
	h.confirm(two, named, one)

	if v, _ := h.c.JobVerdict(two.ID); v.Ready == NotReady {
		t.Errorf("two credentials: verdict %+v, want undecided", v)
	}
	if v, _ := h.c.JobVerdict(named.ID); v.Ready == NotReady {
		t.Errorf("named credential: verdict %+v, want undecided", v)
	}
	if heldIDs(h.holder.Calls()) != "3" {
		t.Fatalf("holds %+v, want only job 3", h.holder.Calls())
	}
	if r := h.holder.Calls()[0].reason; !strings.HasPrefix(r, "pelican-man: the job's credential cannot read input osdf:///ns/a (every origin refused it at ") {
		t.Errorf("reason = %q", r)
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
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/image.sif", http.StatusNotFound)
	job := idleJob(1, epoch.Add(-time.Hour), "")
	job.ContainerImage = "osdf:///ns/image.sif"
	h.confirm(job)
	v, ok := h.c.JobVerdict(job.ID)
	if !ok || v.Ready != NotReady {
		t.Fatalf("container image verdict %+v, %v", v, ok)
	}
	calls := h.holder.Calls()
	if len(calls) != 1 || !strings.Contains(calls[0].constraint, `ContainerImage =?= "osdf:///ns/image.sif"`) {
		t.Fatalf("hold %+v does not pin the container image", calls)
	}
}

func TestCacheIsNeverConsulted(t *testing.T) {
	// The object exists at the origin; a cache would answer 404.
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	job := idleJob(9, epoch.Add(-time.Hour), "osdf:///ns/fresh")
	h.confirm(job)
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready != Ready || v.Inputs[0].State != StateOK {
		t.Fatalf("verdict %+v, want ok from the origin", v)
	}
	if n := h.fed.cacheHits.Load(); n != 0 {
		t.Errorf("cache read %d times", n)
	}
	if len(h.holder.Calls()) != 0 {
		t.Fatal("held although the origin has the object")
	}
}

func TestNoDirectReadOriginIsUnknown(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setDirector(func(w http.ResponseWriter, _ string) bool {
		w.WriteHeader(http.StatusMethodNotAllowed)
		_, _ = w.Write([]byte(`{"status":"error","msg":"Discovered sources for the namespace, but none support the request"}`))
		return true
	})
	job := idleJob(4, epoch.Add(-time.Hour), "osdf:///ns/obj")
	h.confirm(job)
	v, _ := h.c.JobVerdict(job.ID)
	if v.Ready != ReadinessUnknown || v.Inputs[0].State != StateUnknown || v.Inputs[0].Holdable {
		t.Fatalf("verdict %+v, want unknown", v)
	}
	if h.fed.originHits.Load() != 0 || h.fed.cacheHits.Load() != 0 {
		t.Error("an object read was made without a direct-read origin")
	}
	if len(h.holder.Calls()) != 0 {
		t.Fatal("held without a direct-read origin")
	}
}

func TestOnlyAllowedFederationsAreContacted(t *testing.T) {
	var otherHits atomic.Int64
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherHits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(other.Close)
	otherHost := strings.TrimPrefix(other.URL, "https://")

	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	ownHost := strings.TrimPrefix(h.fed.srv.URL, "https://")
	foreign := idleJob(1, epoch.Add(-time.Hour), "pelican://"+otherHost+"/ns/missing")
	own := idleJob(2, epoch.Add(-time.Hour), "pelican://"+ownHost+"/ns/missing")
	h.confirm(foreign, own)

	v, _ := h.c.JobVerdict(foreign.ID)
	if v.Inputs[0].State != StateUnknown || v.Inputs[0].Holdable {
		t.Fatalf("foreign federation: verdict %+v, want unknown", v)
	}
	if !strings.Contains(v.Inputs[0].Detail, "not in the allowed federations") {
		t.Errorf("detail = %q", v.Inputs[0].Detail)
	}
	if n := otherHits.Load(); n != 0 {
		t.Fatalf("a federation not on the list was contacted %d times", n)
	}
	if st := h.c.Stats(); st.DirectorQueriesTotal != 1 {
		t.Errorf("director queries = %d, want 1 (the allowed federation only)", st.DirectorQueriesTotal)
	}
	if v, _ := h.c.JobVerdict(own.ID); v.Inputs[0].State != StateNotFound {
		t.Errorf("allowed pelican:// federation: verdict %+v, want not-found", v)
	}
	if heldIDs(h.holder.Calls()) != "2" {
		t.Fatalf("hold calls %+v, want only job 2", h.holder.Calls())
	}

	// An explicit list without the OSDF host turns osdf:// off as well.
	h2 := newHarness(t, testConfig(ModeEnforcing), nil)
	h2.c.SetSources(newTestProber(h2.fed, []string{"https://" + otherHost}), nil)
	job := idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/missing")
	h2.c.Cycle(context.Background(), []Job{job})
	if v, _ := h2.c.JobVerdict(job.ID); v.Inputs[0].State != StateUnknown {
		t.Errorf("osdf:// with OSDF not allowed: verdict %+v, want unknown", v)
	}
	if h2.fed.directorHits.Load() != 0 {
		t.Error("the OSDF director was contacted although not allowed")
	}
}

func TestPlainHTTPIsNeverUsed(t *testing.T) {
	t.Run("http origin", func(t *testing.T) {
		h := newHarness(t, testConfig(ModeEnforcing), nil)
		h.fed.setDirector(func(w http.ResponseWriter, p string) bool {
			w.Header().Set("X-Pelican-Namespace", "namespace=/ns, require-token=false")
			w.Header().Set("Location", "http://"+strings.TrimPrefix(h.fed.srv.URL, "https://")+"/origin"+p)
			w.WriteHeader(http.StatusTemporaryRedirect)
			return true
		})
		h.fed.setOrigin("/ns/missing", http.StatusNotFound)
		job := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/missing")
		h.confirm(job)
		if v, _ := h.c.JobVerdict(job.ID); v.Inputs[0].State != StateUnknown || v.Inputs[0].Holdable {
			t.Fatalf("verdict %+v, want unknown", v)
		}
		if h.fed.originHits.Load() != 0 {
			t.Error("probed a non-https origin")
		}
	})
	t.Run("http discovery", func(t *testing.T) {
		h := newHarness(t, testConfig(ModeEnforcing), nil)
		httpURL := "http://" + strings.TrimPrefix(h.fed.srv.URL, "https://")
		h.c.SetSources(NewProber(httpURL, nil), nil)
		job := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/missing")
		h.c.Cycle(context.Background(), []Job{job})
		if v, _ := h.c.JobVerdict(job.ID); v.Inputs[0].State != StateUnknown {
			t.Fatalf("verdict %+v, want unknown", v)
		}
		if h.fed.directorHits.Load() != 0 {
			t.Error("contacted a federation over http")
		}
	})
}

func TestServerTextStaysOutOfAdsAndReasons(t *testing.T) {
	const remote = "REMOTE-TEXT"
	cfg := testConfig(ModeEnforcing)
	h := newHarness(t, cfg, staticCreds{"alice": {"scitokens": makeJWT(t, map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/"})}})
	h.fed.setDirector(func(w http.ResponseWriter, p string) bool {
		switch {
		case strings.HasSuffix(p, "/gone"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"msg":"No sources reported possession of the object: ` + remote + `"}`))
		case strings.HasSuffix(p, "/other"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"msg":"` + remote + `"}`))
		default:
			w.Header().Set("X-Pelican-Namespace", "namespace=/ns "+remote+", require-token=true")
			w.Header().Set("X-Pelican-Authorization", "issuer=https://issuer.example/"+remote)
			w.Header().Set("Link", "<"+h.fed.srv.URL+"/origin"+p+">; pri=1")
			w.Header().Set("Location", h.fed.srv.URL+"/origin"+p+"?directread")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}
		return true
	})
	h.fed.setOrigin("/ns/denied", http.StatusForbidden)
	h.fed.setOrigin("/ns/missing", http.StatusNotFound)
	h.fed.setOrigin("/ns/broken", http.StatusBadGateway)
	jobs := []Job{
		idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/gone"),
		idleJob(2, epoch.Add(-time.Hour), "osdf:///ns/other"),
		idleJob(3, epoch.Add(-time.Hour), "osdf:///ns/denied"),
		idleJob(4, epoch.Add(-time.Hour), "osdf:///ns/missing"),
		idleJob(5, epoch.Add(-time.Hour), "osdf:///ns/broken"),
	}
	for i := range jobs {
		jobs[i].OAuthServices = "scitokens"
	}
	h.confirm(jobs...)

	for _, st := range h.c.URLStates() {
		if strings.Contains(st.Detail, remote) || strings.Contains(st.Detail, "127.0.0.1") {
			t.Errorf("server text in URL state detail %q", st.Detail)
		}
	}
	for _, j := range jobs {
		v, _ := h.c.JobVerdict(j.ID)
		if strings.Contains(v.HoldReason, remote) || strings.Contains(v.Inputs[0].Detail, remote) || strings.Contains(v.Inputs[0].Detail, "127.0.0.1") {
			t.Errorf("server text in verdict %+v", v)
		}
	}
	calls := h.holder.Calls()
	if heldIDs(calls) != "3" {
		t.Fatalf("hold calls %+v, want job 3 (denied)", calls)
	}
	for _, c := range calls {
		if strings.Contains(c.reason, remote) || strings.Contains(c.reason, "127.0.0.1") {
			t.Errorf("server text in hold reason %q", c.reason)
		}
	}
	var debugHas, infoHas bool
	for _, line := range strings.Split(h.log.all(), "\n") {
		if strings.Contains(line, remote) {
			if strings.HasPrefix(line, "DEBUG ") {
				debugHas = true
			} else {
				infoHas = true
			}
		}
	}
	if infoHas {
		t.Error("server text logged above debug")
	}
	if !debugHas {
		t.Error("the director's message is not in the debug log")
	}
}

func TestSetSourcesDoesNotWaitForACycle(t *testing.T) {
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.fed.mu.Lock()
	h.fed.originDelay = 1500 * time.Millisecond
	h.fed.mu.Unlock()
	jobs := []Job{
		idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/a"),
		idleJob(2, epoch.Add(-time.Hour), "osdf:///ns/b"),
	}
	done := make(chan struct{})
	go func() { h.c.Cycle(context.Background(), jobs); close(done) }()
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	h.c.SetSources(newTestProber(h.fed, nil), nil)
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("SetSources blocked %s behind a validation cycle", d.Round(100*time.Millisecond))
	}
	<-done
	h.fed.mu.Lock()
	h.fed.originDelay = 0
	h.fed.mu.Unlock()

	// The next cycle uses the new sources with empty caches.
	hits := h.fed.directorHits.Load()
	h.c.Cycle(context.Background(), jobs)
	if h.fed.directorHits.Load() == hits {
		t.Error("caches survived a change of sources")
	}
}

func TestHostCaseAndStashSpellingShareAKey(t *testing.T) {
	a, _ := ParseInputURL("pelican://osg-htc.org/ns/obj")
	b, _ := ParseInputURL("pelican://OSG-HTC.org/ns/obj")
	if a.Key != b.Key {
		t.Fatalf("one object, two keys: %q vs %q", a.Key, b.Key)
	}
	h := newHarness(t, testConfig(ModeEnforcing), nil)
	h.c.Cycle(context.Background(), []Job{
		idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/obj"),
		idleJob(2, epoch.Add(-time.Hour), "stash:///ns/obj"),
		idleJob(3, epoch.Add(-time.Hour), "osdf://ns/obj"),
	})
	if n := h.fed.directorHits.Load(); n != 1 {
		t.Fatalf("one object cost %d director lookups", n)
	}
}
