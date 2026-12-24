// Package statuspage is pelican-web's read-only page for access-point
// administrators: what pelican-man's rate limits, sandbox validation and
// shadow hook are doing, from the ads pelican-man publishes to the collector.
package statuspage

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	htcondor "github.com/htcondor/golang-htcondor"
	"golang.org/x/sync/singleflight"
)

// Path is where the page is served; its static files are under Path + "/static/".
const Path = "/status"

// contentSecurityPolicy allows the page's own script and stylesheet and
// nothing else: no inline script or style, no connections, no framing.
const contentSecurityPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; " +
	"base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// queryTimeout bounds the collector queries behind one page.
const queryTimeout = 20 * time.Second

// cacheTTL is how long one reading of the collector serves page loads.
const cacheTTL = 10 * time.Second

//go:embed templates/status.html
var templateFS embed.FS

//go:embed static
var staticFS embed.FS

// AdSource returns collector ads matching constraint, with the given
// attributes.
type AdSource interface {
	Ads(ctx context.Context, constraint string, projection []string) ([]*classad.ClassAd, error)
}

// Identifier names the authenticated caller of a request; ok is false when
// the request carries no identity.
type Identifier func(r *http.Request) (caller Caller, ok bool)

// Config wires the page.
type Config struct {
	Source AdSource
	// ScheddName selects the ads of the pelican-man that manages this
	// access point's schedd: the value pelican-man publishes as ScheddName.
	ScheddName string
	Identify   Identifier
	// SuperUsers returns the schedd's QUEUE_SUPER_USERS: who may see the
	// page.
	SuperUsers func() SuperUserList
	// Accounts resolves local accounts for SuperUsers' entries; nil
	// matches by name only.
	Accounts Accounts
	// Logf receives refusals and query failures; may be nil.
	Logf func(format string, args ...any)
	// Now is replaced in tests.
	Now func() time.Time
}

// Handler serves the page and its static files.
type Handler struct {
	cfg    Config
	tmpl   *template.Template
	static http.Handler

	flight singleflight.Group
	mu     sync.Mutex
	cached *collectorAds
}

// New builds the Handler.
func New(cfg Config) *Handler {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	tmpl := template.Must(template.New("status.html").Funcs(template.FuncMap{
		"window": windowText,
	}).ParseFS(templateFS, "templates/status.html"))
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		panic(err) // the embedded tree is fixed at build time
	}
	return &Handler{
		cfg:    cfg,
		tmpl:   tmpl,
		static: http.StripPrefix(Path+"/static/", http.FileServer(http.FS(sub))),
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w)
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// The static files are the page's own script and stylesheet, the same
	// for everyone and holding no data, so they are served without asking
	// who the caller is.
	if strings.HasPrefix(r.URL.Path, Path+"/static/") {
		h.static.ServeHTTP(w, r)
		return
	}
	if !h.authorize(w, r) {
		return
	}
	if r.URL.Path != Path {
		http.NotFound(w, r)
		return
	}
	h.servePage(w, r)
}

func setSecurityHeaders(w http.ResponseWriter) {
	hdr := w.Header()
	hdr.Set("Content-Security-Policy", contentSecurityPolicy)
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Set("Referrer-Policy", "no-referrer")
	hdr.Set("Cache-Control", "no-store")
}

// authorize refuses a caller without an identity (401) or with one that is
// not a queue super user (403).
func (h *Handler) authorize(w http.ResponseWriter, r *http.Request) bool {
	caller := Caller{UID: -1}
	var ok bool
	if h.cfg.Identify != nil {
		caller, ok = h.cfg.Identify(r)
	}
	if !ok || (caller.Name == "" && caller.UID < 0) {
		h.logf("status page: refused an unauthenticated request from %s", r.RemoteAddr)
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "Authentication required.", http.StatusUnauthorized)
		return false
	}
	supers := SuperUserList{CondorUID: -1}
	if h.cfg.SuperUsers != nil {
		supers = h.cfg.SuperUsers()
	}
	if !supers.Contains(r.Context(), caller, h.cfg.Accounts) {
		who := caller.Name
		if who == "" {
			who = fmt.Sprintf("uid %d", caller.UID)
		}
		h.logf("status page: refused %s, who is not in QUEUE_SUPER_USERS", who)
		http.Error(w, fmt.Sprintf("%s is not in QUEUE_SUPER_USERS.", who), http.StatusForbidden)
		return false
	}
	return true
}

// collectorAds is one reading of the collector, shared by the page loads
// within cacheTTL of it.
type collectorAds struct {
	ads, sandboxes []*classad.ClassAd
	err            error
	at             time.Time
}

// cachedAds returns the collector's ads, read at most once per cacheTTL;
// concurrent loads that find no fresh reading share one query.
func (h *Handler) cachedAds(ctx context.Context) collectorAds {
	h.mu.Lock()
	cached := h.cached
	h.mu.Unlock()
	if cached != nil {
		if age := h.cfg.Now().Sub(cached.at); age >= 0 && age < cacheTTL {
			return *cached
		}
	}
	ch := h.flight.DoChan("ads", func() (any, error) {
		got := h.queryAds()
		got.at = h.cfg.Now()
		h.mu.Lock()
		h.cached = &got
		h.mu.Unlock()
		return got, nil
	})
	select {
	case res := <-ch:
		return res.Val.(collectorAds)
	case <-ctx.Done():
		return collectorAds{err: ctx.Err()}
	}
}

// queryAds reads the page's ads from the collector. The query is the
// daemon's own work, not the caller's, and outlives a caller that goes away,
// since other loads may be waiting on it.
func (h *Handler) queryAds() collectorAds {
	if h.cfg.Source == nil {
		return collectorAds{err: fmt.Errorf("no collector configured")}
	}
	ctx, cancel := context.WithTimeout(htcondor.WithDaemonCredential(context.Background(), "status page"), queryTimeout)
	defer cancel()

	scheddMatch := "ScheddName =?= " + classAdString(h.cfg.ScheddName)
	types := []string{typeManager, typeLimit, typeValidation, typeHook}
	for i, t := range types {
		types[i] = "MyType =?= " + classAdString(t)
	}
	var got collectorAds
	got.ads, got.err = h.cfg.Source.Ads(ctx, "("+strings.Join(types, " || ")+") && "+scheddMatch, adProjection)
	if got.err == nil {
		got.sandboxes, got.err = h.cfg.Source.Ads(ctx,
			"MyType =?= "+classAdString(typeSandbox)+" && ValidationState isnt undefined && "+scheddMatch, sandboxProjection)
	}
	if got.err != nil {
		h.logf("status page: collector query failed: %v", got.err)
	}
	return got
}

func (h *Handler) servePage(w http.ResponseWriter, r *http.Request) {
	got := h.cachedAds(r.Context())
	p := buildPage(h.cfg.ScheddName, got.ads, got.sandboxes, h.cfg.Now())
	if got.err != nil {
		p.QueryError = got.err.Error()
	}

	var buf bytes.Buffer
	if err := h.tmpl.Execute(&buf, p); err != nil {
		h.logf("status page: rendering failed: %v", err)
		http.Error(w, "Rendering failed.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(buf.Bytes())
}

func (h *Handler) logf(format string, args ...any) {
	if h.cfg.Logf != nil {
		h.cfg.Logf(format, args...)
	}
}

// classAdString quotes s as a ClassAd string literal.
func classAdString(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}
