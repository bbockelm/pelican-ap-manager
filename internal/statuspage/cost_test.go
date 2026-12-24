package statuspage

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
)

// Concurrent page loads share one reading of the collector.
func TestConcurrentLoadsShareOneQuery(t *testing.T) {
	src := &fakeSource{ads: sampleAds(t, ""), delay: 50 * time.Millisecond}
	h := New(adminConfig(src))
	const loads = 50
	var wg sync.WaitGroup
	for range loads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodHead, Path, nil))
		}()
	}
	wg.Wait()
	if n := src.queries(); n != 2 {
		t.Errorf("%d concurrent loads issued %d collector queries, want 2", loads, n)
	}
}

// A reading serves the loads within cacheTTL of it; a later load reads again.
func TestCollectorReadingExpires(t *testing.T) {
	src := &fakeSource{ads: sampleAds(t, "")}
	now := testNow
	cfg := adminConfig(src)
	cfg.Now = func() time.Time { return now }
	h := New(cfg)

	get(t, h, Path)
	now = now.Add(cacheTTL - time.Second)
	get(t, h, Path)
	if n := src.queries(); n != 2 {
		t.Errorf("two loads within %v: %d queries, want 2", cacheTTL, n)
	}
	now = now.Add(2 * time.Second)
	get(t, h, Path)
	if n := src.queries(); n != 4 {
		t.Errorf("a load after %v: %d queries, want 4", cacheTTL, n)
	}
}

// Each query names the attributes it needs, and those are all the page
// reads: a collector that returns only them gives the same page.
func TestQueriesProjectWhatThePageReads(t *testing.T) {
	full := &fakeSource{ads: sampleAds(t, "")}
	projected := &fakeSource{ads: sampleAds(t, ""), project: true}
	_, want := get(t, New(adminConfig(full)), Path)
	_, got := get(t, New(adminConfig(projected)), Path)
	for _, p := range projected.projections {
		if len(p) == 0 || slices.Contains(p, "*") {
			t.Errorf("a query asked for every attribute: %q", p)
		}
	}
	if got != want {
		t.Error("the page differs when the collector returns only the projected attributes")
	}
}

// Every attribute name model.go reads is in a projection. Words that are
// labels, ad types or nested-ad attributes are not attributes of the ads
// queried.
func TestProjectionsCoverModel(t *testing.T) {
	notAttributes := map[string]bool{
		"Longest": true, "Median": true, "Ready": true, "Requests": true, "Undecided": true,
		typeManager: true, typeLimit: true, typeValidation: true, typeSandbox: true, typeHook: true,
		"Time": true, "Jobs": true, "JobCount": true, "Held": true, "Reason": true, "Failure": true,
	}
	f, err := parser.ParseFile(token.NewFileSet(), "model.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	attrLike := regexp.MustCompile(`^[A-Z][A-Za-z0-9]+$`)
	ast.Inspect(f, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		name, err := strconv.Unquote(lit.Value)
		if err != nil || !attrLike.MatchString(name) || notAttributes[name] {
			return true
		}
		if !slices.Contains(adProjection, name) && !slices.Contains(sandboxProjection, name) {
			t.Errorf("model.go reads %s, which no query projects", name)
		}
		return true
	})
}

// The static files are served without identifying the caller.
func TestStaticFilesSkipIdentity(t *testing.T) {
	var identified atomic.Int32
	cfg := adminConfig(&fakeSource{})
	cfg.Identify = func(*http.Request) (Caller, bool) {
		identified.Add(1)
		return Caller{UID: -1}, false
	}
	h := New(cfg)
	for _, path := range []string{Path + "/static/status.js", Path + "/static/status.css"} {
		resp, _ := get(t, h, path)
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s: status %d", path, resp.StatusCode)
		}
		if resp.Header.Get("Content-Security-Policy") == "" {
			t.Errorf("%s has no CSP", path)
		}
	}
	if n := identified.Load(); n != 0 {
		t.Errorf("static files identified the caller %d times", n)
	}
	if resp, _ := get(t, h, Path); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("the page itself: status %d, want 401", resp.StatusCode)
	}
}

// The collector query is the daemon's own work.
func TestQueryUsesDaemonCredential(t *testing.T) {
	src := &fakeSource{ads: sampleAds(t, "")}
	get(t, New(adminConfig(src)), Path)
	if len(src.contexts) == 0 {
		t.Fatal("no query")
	}
	for _, ctx := range src.contexts {
		if origin, reason := htcondor.CredentialOriginFromContext(ctx); origin != htcondor.OriginDaemon || reason != "status page" {
			t.Errorf("query context: origin %v, reason %q", origin, reason)
		}
	}
}
