package hookapi

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// fakeFed is a stand-in federation: discovery, director and origin in one
// https server, and two caches in their own.
type fakeFed struct {
	fed    *httptest.Server
	caches [2]*httptest.Server

	mu            sync.Mutex
	originDigest  string // Digest header value; "" sends none
	originStatus  int
	cacheDigest   string
	honorHint     bool
	appliedHeader bool // send X-Pelican-Client-Location-Applied when honoring
	directorDelay time.Duration
	originDelay   time.Duration
	hints         []string

	originHeads    atomic.Int64
	directorObject atomic.Int64
	directorOrigin atomic.Int64
	debugRequests  atomic.Int64
	prestages      atomic.Int64
	cacheHeads     atomic.Int64
	requests       atomic.Int64
}

func newFakeFed(t *testing.T) *fakeFed {
	t.Helper()
	f := &fakeFed{originDigest: "crc32c=0a1b2c3d", originStatus: http.StatusOK, honorHint: true, appliedHeader: true}
	for i := range f.caches {
		f.caches[i] = httptest.NewTLSServer(http.HandlerFunc(f.serveCache))
		t.Cleanup(f.caches[i].Close)
	}
	f.fed = httptest.NewTLSServer(http.HandlerFunc(f.serveFed))
	t.Cleanup(f.fed.Close)
	return f
}

func (f *fakeFed) set(fn func(f *fakeFed)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeFed) get() fakeFed {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fakeFed{originDigest: f.originDigest, originStatus: f.originStatus, cacheDigest: f.cacheDigest,
		honorHint: f.honorHint, appliedHeader: f.appliedHeader, directorDelay: f.directorDelay, originDelay: f.originDelay}
}

func (f *fakeFed) serveFed(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	cfg := f.get()
	const originPrefix = "/director/api/v1.0/director/origin"
	const objectPrefix = "/director/api/v1.0/director/object"
	switch {
	case r.URL.Path == "/.well-known/pelican-configuration":
		_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": f.fed.URL + "/director"})
	case strings.HasPrefix(r.URL.Path, originPrefix):
		f.directorOrigin.Add(1)
		sleep(r.Context(), cfg.directorDelay)
		obj := strings.TrimPrefix(r.URL.Path, originPrefix)
		target := f.fed.URL + "/origin" + obj
		w.Header().Set("X-Pelican-Namespace", "namespace=/test, require-token=false")
		w.Header().Set("Link", fmt.Sprintf(`<%s>; rel="duplicate"; pri=1; depth=1`, target))
		w.Header().Set("Location", target+"?"+r.URL.RawQuery)
		w.WriteHeader(http.StatusTemporaryRedirect)
	case strings.HasPrefix(r.URL.Path, objectPrefix):
		f.directorObject.Add(1)
		sleep(r.Context(), cfg.directorDelay)
		hint := r.Header.Get("X-Pelican-Client-Location")
		f.mu.Lock()
		f.hints = append(f.hints, hint)
		f.mu.Unlock()
		obj := strings.TrimPrefix(r.URL.Path, objectPrefix)
		w.Header().Set("X-Pelican-Namespace", "namespace=/test, require-token=false")
		// Listed out of order; pri decides.
		w.Header().Set("Link", fmt.Sprintf(`<%s%s>; rel="duplicate"; pri=2; depth=1, <%s%s>; rel="duplicate"; pri=1; depth=1`,
			f.caches[1].URL, obj, f.caches[0].URL, obj))
		w.Header().Set("Location", f.caches[0].URL+obj)
		if cfg.honorHint && cfg.appliedHeader && hint != "" {
			w.Header().Set("X-Pelican-Client-Location-Applied", hint)
		}
		w.WriteHeader(http.StatusTemporaryRedirect)
		if r.Header.Get("X-Pelican-Debug") == "true" {
			f.debugRequests.Add(1)
			info := map[string]any{"ipAddr": "127.0.0.1"}
			if cfg.honorHint {
				info["locationHint"] = hint
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"clientInfo": info})
		}
	case strings.HasPrefix(r.URL.Path, "/origin/"):
		f.originHeads.Add(1)
		sleep(r.Context(), cfg.originDelay)
		if cfg.originDigest != "" {
			w.Header().Set("Digest", cfg.originDigest)
		}
		w.WriteHeader(cfg.originStatus)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeFed) serveCache(w http.ResponseWriter, r *http.Request) {
	cfg := f.get()
	switch {
	case r.URL.Path == prestagePath:
		f.prestages.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "status: queued\nstatus: active,offset=1\nsuccess: ok\n")
	case r.Method == http.MethodHead:
		f.cacheHeads.Add(1)
		if cfg.cacheDigest != "" {
			w.Header().Set("Digest", cfg.cacheDigest)
		}
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func (f *fakeFed) cacheURL(i int) string {
	c, _ := shadowhook.CacheBase(f.caches[i].URL)
	return c
}

// preparer builds a Preparer that trusts the fake federation.
func (f *fakeFed) preparer(t *testing.T, cfg Config) *Preparer {
	t.Helper()
	prober := sandboxcheck.NewProber(f.fed.URL, nil)
	client := f.fed.Client()
	client.Timeout = 10 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	prober.Client = client
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p := NewPreparer(ctx, cfg, prober, nil, nil, nil)
	pool := x509.NewCertPool()
	pool.AddCert(f.fed.Certificate())
	for _, c := range f.caches {
		pool.AddCert(c.Certificate())
	}
	p.setRootCAs(pool)
	return p
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.RequestRate = 100
	cfg.Budget = 10 * time.Second
	return cfg
}

func locationEP(hint string) shadowhook.EPInfo {
	return shadowhook.EPInfo{MachineAttrs: map[string]string{shadowhook.MachineAttr(shadowhook.MachineClientLocation): hint}}
}

func testJob(inputs string) Job {
	return Job{ID: sandboxcheck.JobID{Cluster: 1, Proc: 0}, Owner: "alice", TransferInput: inputs}
}
