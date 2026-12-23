package hookapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
	"golang.org/x/time/rate"
)

// Job is the part of a queued job the preparation reads. It comes from the
// job queue, never from the caller.
type Job struct {
	ID             sandboxcheck.JobID
	Owner          string
	OsUser         string
	TransferInput  string
	ContainerImage string
	// OAuthServices is the job's OAuthServicesNeeded.
	OAuthServices string
}

// Logger receives the API's log lines.
type Logger interface {
	Infof(format string, args ...any)
	Debugf(format string, args ...any)
}

// VerdictFunc returns the sandbox validator's verdict for a job.
type VerdictFunc func(sandboxcheck.JobID) (sandboxcheck.JobVerdict, bool)

// maxInputs bounds the inputs one request works on.
const maxInputs = 256

// Preparer does the per-job work. Its caches and rate limit are shared by
// every request.
type Preparer struct {
	mu       sync.Mutex
	cfg      Config
	limiter  *rate.Limiter
	prober   *sandboxcheck.Prober
	creds    sandboxcheck.CredentialSource
	verdicts VerdictFunc
	log      Logger
	now      func() time.Time

	// rootCAs verifies caches (handshakes, prestage, HEAD); nil means the
	// system pool.
	rootCAs     *x509.CertPool
	cacheClient *http.Client

	// bg outlives requests: prestages continue on it.
	bg          context.Context
	prestageSem chan struct{}

	stats counters

	cacheMu sync.Mutex
	// sorts: the director's cache order per (federation, hint, namespace),
	// or per object while its namespace is unknown.
	sorts   map[string]sortEntry
	pins    map[string]pinEntry
	origins map[string]originEntry
	sums    map[string]sumEntry
	// discovered: federations whose discovery the prober has cached.
	discovered map[string]time.Time
	// appliedHeader: directors seen sending X-Pelican-Client-Location-Applied,
	// with when; debug output is not requested from them.
	appliedHeader map[string]time.Time
	flights       map[string]chan struct{}
}

type sortEntry struct {
	ns      sandboxcheck.NamespaceInfo
	prefix  string // namespace prefix the entry covers
	caches  []string
	honored bool
	ok      bool
	expires time.Time
}

type pinEntry struct {
	pins    []string
	expires time.Time
}

type originEntry struct {
	loc     sandboxcheck.OriginLocations
	ok      bool
	expires time.Time
}

type sumEntry struct {
	values  []shadowhook.Checksum
	at      time.Time
	expires time.Time
}

// NewPreparer builds a Preparer. bg bounds prestages that continue after a
// request has answered; creds may be nil (protected namespaces are then
// skipped); verdicts may be nil.
func NewPreparer(bg context.Context, cfg Config, prober *sandboxcheck.Prober, creds sandboxcheck.CredentialSource, verdicts VerdictFunc, log Logger) *Preparer {
	p := &Preparer{
		cfg:        cfg,
		limiter:    newLimiter(cfg.RequestRate),
		prober:     prober,
		creds:      creds,
		verdicts:   verdicts,
		log:        log,
		now:        time.Now,
		bg:         bg,
		sorts:      map[string]sortEntry{},
		pins:       map[string]pinEntry{},
		origins:    map[string]originEntry{},
		sums:       map[string]sumEntry{},
		flights:    map[string]chan struct{}{},
		discovered: map[string]time.Time{},

		appliedHeader: map[string]time.Time{},
	}
	p.prestageSem = make(chan struct{}, max(cfg.MaxPrestages, 1))
	p.setRootCAs(nil)
	return p
}

func newLimiter(r float64) *rate.Limiter {
	if r <= 0 {
		return rate.NewLimiter(0, 0)
	}
	return rate.NewLimiter(rate.Limit(r), burstFor(r))
}

// setRootCAs sets the pool caches are verified against and rebuilds the
// cache client: no redirects (a token must not follow one), no overall
// timeout (prestage responses stream; contexts bound them).
func (p *Preparer) setRootCAs(pool *x509.CertPool) {
	p.rootCAs = pool
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	p.cacheClient = &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// SetConfig applies a reconfiguration. Caches are kept; the prestage cap
// applies to prestages started afterwards.
func (p *Preparer) SetConfig(cfg Config) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cfg.RequestRate != p.cfg.RequestRate {
		p.limiter = newLimiter(cfg.RequestRate)
	}
	if cfg.MaxPrestages != p.cfg.MaxPrestages {
		p.prestageSem = make(chan struct{}, max(cfg.MaxPrestages, 1))
	}
	p.cfg = cfg
}

// SetSources replaces the prober and credential source and drops the caches
// filled through the old ones.
func (p *Preparer) SetSources(prober *sandboxcheck.Prober, creds sandboxcheck.CredentialSource) {
	p.mu.Lock()
	p.prober, p.creds = prober, creds
	p.mu.Unlock()
	p.cacheMu.Lock()
	p.sorts = map[string]sortEntry{}
	p.origins = map[string]originEntry{}
	p.sums = map[string]sumEntry{}
	p.discovered = map[string]time.Time{}
	p.appliedHeader = map[string]time.Time{}
	p.cacheMu.Unlock()
}

// Config returns the configuration in force.
func (p *Preparer) Config() Config {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cfg
}

// Stats returns the counters.
func (p *Preparer) Stats() Stats { return p.stats.snapshot() }

func (p *Preparer) sources() (*sandboxcheck.Prober, sandboxcheck.CredentialSource, *rate.Limiter, chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.prober, p.creds, p.limiter, p.prestageSem
}

// take waits for one token from the shared limiter. It refuses, counting a
// rate-limited request, when the token would not come before ctx's deadline.
func (p *Preparer) take(ctx context.Context) bool {
	_, _, l, _ := p.sources()
	if l.Limit() <= 0 {
		p.stats.rateLimited.Add(1)
		return false
	}
	r := l.Reserve()
	if !r.OK() {
		p.stats.rateLimited.Add(1)
		return false
	}
	d := r.Delay()
	if dl, ok := ctx.Deadline(); ok && time.Now().Add(d).After(dl) {
		r.Cancel()
		p.stats.rateLimited.Add(1)
		return false
	}
	if d > 0 {
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			r.Cancel()
			p.stats.rateLimited.Add(1)
			return false
		}
	}
	if ctx.Err() != nil {
		return false
	}
	p.stats.outbound.Add(1)
	return true
}

// dedupe runs fn unless another request is running it for key; then it
// waits for that one (or ctx). Callers re-read the cache afterwards.
func (p *Preparer) dedupe(ctx context.Context, key string, fn func()) {
	p.cacheMu.Lock()
	if ch, ok := p.flights[key]; ok {
		p.cacheMu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		return
	}
	ch := make(chan struct{})
	p.flights[key] = ch
	p.cacheMu.Unlock()
	defer func() {
		p.cacheMu.Lock()
		delete(p.flights, key)
		p.cacheMu.Unlock()
		close(ch)
	}()
	fn()
}

func (p *Preparer) debugf(format string, args ...any) {
	if p.log != nil {
		p.log.Debugf(format, args...)
	}
}

func (p *Preparer) infof(format string, args ...any) {
	if p.log != nil {
		p.log.Infof(format, args...)
	}
}

// hookInput is one single-object Pelican input of a job.
type hookInput struct {
	raw string
	in  sandboxcheck.InputURL
	key string // objectKey
}

// hookInputs lists the job's single-object inputs in allowed federations:
// TransferInput entries, then the container image. Directory and recursive
// inputs (trailing "/", ?recursive) and packed inputs (pack=) are skipped.
func hookInputs(job Job, prober *sandboxcheck.Prober) []hookInput {
	var out []hookInput
	seen := map[string]bool{}
	items := strings.Split(job.TransferInput, ",")
	if job.ContainerImage != "" {
		items = append(items, job.ContainerImage)
	}
	for _, item := range items {
		raw := strings.TrimSpace(item)
		in, ok := sandboxcheck.ParseInputURL(raw)
		if !ok || !singleObject(raw) || prober.Allowed(in) != nil {
			continue
		}
		key := objectKey(prober, in)
		k := key + "|" + in.TokenName
		if key == "" || seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, hookInput{raw: raw, in: in, key: key})
		if len(out) == maxInputs {
			break
		}
	}
	return out
}

// singleObject rejects directory, recursive and packed input URLs.
func singleObject(raw string) bool {
	base, query, _ := strings.Cut(raw, "?")
	base, _, _ = strings.Cut(base, "#")
	if strings.HasSuffix(base, "/") {
		return false
	}
	for _, kv := range strings.FieldsFunc(query, func(r rune) bool { return r == '&' || r == ';' }) {
		k, _, _ := strings.Cut(kv, "=")
		switch strings.ToLower(k) {
		case "recursive", "pack":
			return false
		}
	}
	return true
}
