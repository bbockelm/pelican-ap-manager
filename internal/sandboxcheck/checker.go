package sandboxcheck

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// HoldReasonPrefix starts every hold reason this package writes. A job whose
// LastHoldReason carries it was held by pelican-man and released by someone
// since; it is not checked or held again.
const HoldReasonPrefix = "pelican-man:"

// jobStatusIdle is HTCondor's JobStatus for an idle job.
const jobStatusIdle = 1

// expirySlack: a credential expiring within this long is not presented in a
// probe, because a refusal could then be the expiry rather than the scopes.
const expirySlack = time.Minute

// JobID names a job in the queue.
type JobID struct {
	Cluster int64
	Proc    int64
}

func (j JobID) String() string { return fmt.Sprintf("%d.%d", j.Cluster, j.Proc) }

// Job is the part of a job ad the checker reads.
type Job struct {
	ID             JobID
	Status         int64
	Owner          string
	QDate          time.Time
	TransferInput  string
	ContainerImage string
	// OAuthServices is the job's OAuthServicesNeeded.
	OAuthServices  string
	LastHoldReason string
}

// inputs lists the job's Pelican/OSDF inputs: TransferInput, then a container
// image given as a Pelican URL (HTCondor transfers it with the same plugin).
func (j Job) inputs() []InputURL {
	ins := ParseInputList(j.TransferInput)
	if img, ok := ParseInputURL(j.ContainerImage); ok {
		dup := false
		for _, in := range ins {
			if in.Key == img.Key && in.TokenName == img.TokenName {
				dup = true
			}
		}
		if !dup {
			ins = append(ins, img)
		}
	}
	return ins
}

// State is the validation state of one input.
type State string

const (
	// StateOK: the object exists and the job's credential (if one is needed)
	// read it.
	StateOK State = "ok"
	// StateNotFound: a definitive 404 for the object.
	StateNotFound State = "not-found"
	// StateDenied: the job's credentials cannot read the object.
	StateDenied State = "denied"
	// StateError: the last check failed transiently; it is retried.
	StateError State = "error"
	// StatePending: not checked yet, or a fresh check is needed for this job
	// and has not run (rate limited).
	StatePending State = "pending"
	// StateUnknown: the checker cannot decide (no readable credential,
	// probing disabled or credential expired, unparsable token).
	StateUnknown State = "unknown"
)

// Severity orders states for "worst of" summaries: higher is worse.
func (s State) Severity() int {
	switch s {
	case StateNotFound, StateDenied:
		return 5
	case StateError:
		return 4
	case StatePending:
		return 3
	case StateUnknown:
		return 2
	case StateOK:
		return 1
	default:
		return 0
	}
}

// Readiness is the answer to "can this job's inputs be transferred?".
type Readiness string

const (
	// Ready: every Pelican input was verified.
	Ready Readiness = "ready"
	// NotReady: at least one input definitively cannot be transferred.
	NotReady Readiness = "not-ready"
	// ReadinessUnknown: nothing is known to be wrong, but not everything was
	// verified.
	ReadinessUnknown Readiness = "unknown"
)

// InputVerdict is the state of one input of one job.
type InputVerdict struct {
	// URL is the input's Key (no token prefix, no query).
	URL   string
	State State
	// Detail explains a non-OK state. It never contains credential contents.
	Detail string
	// CheckedAt is when the deciding observation started (zero if none).
	CheckedAt time.Time
	// Holdable is set when this input justifies holding the job.
	Holdable bool
}

// JobVerdict is the checker's conclusion about one job.
type JobVerdict struct {
	Job         JobID
	Ready       Readiness
	Inputs      []InputVerdict
	EvaluatedAt time.Time
	// HoldReason is the reason the job is (or would be) held with; empty
	// unless Ready is NotReady.
	HoldReason string
}

// URLState is the most severe state seen for an object URL in the last cycle,
// across every job and credential that references it. Unlike a job's verdict
// it ignores the submission-time rule: a missing object reads not-found here
// even for jobs submitted after the observation.
type URLState struct {
	State     State
	Detail    string
	CheckedAt time.Time
}

// Holder puts jobs on hold.
type Holder interface {
	// HoldJobs holds the jobs matching constraint and returns how many were
	// held.
	HoldJobs(ctx context.Context, constraint, reason string) (int, error)
}

// Logger receives the checker's log lines.
type Logger interface {
	Infof(format string, args ...any)
	Debugf(format string, args ...any)
}

// Config tunes a Checker.
type Config struct {
	Mode Mode
	// RequestRate bounds outbound requests (director lookups and probes), per
	// second, across all jobs. Zero sends none.
	RequestRate float64
	// Probe enables the 1-byte read through the director's redirect.
	Probe bool
	// TTL is how long a conclusive result is reused.
	TTL time.Duration
	// RetryAfter is how long a transient failure is remembered before the
	// check is repeated.
	RetryAfter time.Duration
	// HoldLimit caps the jobs held per cycle.
	HoldLimit int
}

// DefaultConfig is the configuration's defaults.
func DefaultConfig() Config {
	return Config{
		Mode:        ModeObserving,
		RequestRate: 1,
		Probe:       true,
		TTL:         10 * time.Minute,
		RetryAfter:  time.Minute,
		HoldLimit:   100,
	}
}

// burstFor sizes the token bucket: ten seconds of requests, at least one.
func burstFor(r float64) int {
	b := int(r * 10)
	if b < 1 {
		b = 1
	}
	return b
}

// Stats is the checker's monitoring summary.
type Stats struct {
	Mode      Mode
	LastCycle time.Time
	// Last cycle: idle jobs with Pelican inputs, by readiness.
	JobsEvaluated int
	JobsReady     int
	JobsNotReady  int
	JobsUnknown   int
	// Last cycle: job inputs by state.
	InputStates map[State]int
	// Last cycle: jobs that justify a hold, by reason (whether or not held).
	WouldHoldNotFound int
	WouldHoldDenied   int
	// Cumulative since start.
	HeldTotal            int64
	HoldFailuresTotal    int64
	DirectorQueriesTotal int64
	ProbesTotal          int64
	RateLimitedTotal     int64
	TransientTotal       int64
}

// Checker validates job inputs. Cycle runs the checks; the query methods are
// safe to call concurrently with it.
type Checker struct {
	cycleMu sync.Mutex // serializes Cycle; guards the caches below

	prober *Prober
	creds  CredentialSource
	holder Holder
	log    Logger
	now    func() time.Time

	dirCache   map[string]*dirEntry
	probeCache map[probeKey]*probeEntry

	mu        sync.Mutex // guards the fields below
	cfg       Config
	limiter   *rate.Limiter
	verdicts  map[JobID]JobVerdict
	byURL     map[string]URLState
	held      map[JobID]bool
	announced map[JobID]string
	stats     Stats
}

type dirEntry struct {
	res     directorResult
	at      time.Time
	expires time.Time
}

type probeKey struct {
	url    string
	credID string
}

type probeEntry struct {
	res     probeResult
	at      time.Time
	expires time.Time
}

// New builds a Checker. creds may be nil (protected namespaces are then
// undecidable); holder may be nil outside enforcing mode.
func New(cfg Config, prober *Prober, creds CredentialSource, holder Holder, log Logger) *Checker {
	c := &Checker{
		prober:     prober,
		creds:      creds,
		holder:     holder,
		log:        log,
		now:        time.Now,
		limiter:    rate.NewLimiter(rate.Limit(cfg.RequestRate), burstFor(cfg.RequestRate)),
		dirCache:   map[string]*dirEntry{},
		probeCache: map[probeKey]*probeEntry{},
		cfg:        cfg,
		verdicts:   map[JobID]JobVerdict{},
		byURL:      map[string]URLState{},
		held:       map[JobID]bool{},
		announced:  map[JobID]string{},
	}
	c.stats.Mode = cfg.Mode
	return c
}

// SetConfig applies a reconfiguration. Caches are kept.
func (c *Checker) SetConfig(cfg Config) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cfg.RequestRate != c.cfg.RequestRate {
		c.limiter = rate.NewLimiter(rate.Limit(cfg.RequestRate), burstFor(cfg.RequestRate))
	}
	c.cfg = cfg
	c.stats.Mode = cfg.Mode
	if cfg.Mode == ModeOff {
		c.verdicts = map[JobID]JobVerdict{}
		c.byURL = map[string]URLState{}
	}
}

// SetSources replaces the prober and credential source, for a
// reconfiguration that changes the discovery URL or credential directory.
// Caches are dropped, since they were filled through the old sources.
func (c *Checker) SetSources(prober *Prober, creds CredentialSource) {
	c.cycleMu.Lock()
	defer c.cycleMu.Unlock()
	c.prober = prober
	c.creds = creds
	c.dirCache = map[string]*dirEntry{}
	c.probeCache = map[probeKey]*probeEntry{}
}

// allow takes one request from the token bucket.
func (c *Checker) allow() bool {
	c.mu.Lock()
	l := c.limiter
	c.mu.Unlock()
	return l.Allow()
}

// Config returns the current configuration.
func (c *Checker) Config() Config {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cfg
}

// JobVerdict returns the last verdict for an idle job with Pelican inputs.
// ok is false for any other job: one that is not idle, has no Pelican inputs,
// or has not been evaluated yet.
func (c *Checker) JobVerdict(id JobID) (JobVerdict, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.verdicts[id]
	return v, ok
}

// URLVerdict returns the last cycle's state for an object URL (any form
// ParseInputURL accepts).
func (c *Checker) URLVerdict(rawURL string) (URLState, bool) {
	in, ok := ParseInputURL(rawURL)
	if !ok {
		return URLState{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.byURL[in.Key]
	return s, ok
}

// URLStates returns a copy of every object URL's state from the last cycle,
// keyed by InputURL.Key.
func (c *Checker) URLStates() map[string]URLState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]URLState, len(c.byURL))
	for k, v := range c.byURL {
		out[k] = v
	}
	return out
}

// Stats returns the monitoring summary.
func (c *Checker) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.InputStates = make(map[State]int, len(c.stats.InputStates))
	for k, v := range c.stats.InputStates {
		s.InputStates[k] = v
	}
	return s
}

// jobInput pairs a job with one of its inputs.
type jobInput struct {
	job *Job
	in  InputURL
}

// authPlan is what the checker decided about presenting a credential for one
// job input.
type authPlan struct {
	credID     string
	token      string // to present in the probe; empty for public namespaces
	static     coverage
	detail     string
	protected  bool
	usable     bool // a probe can be made (public, or an unexpired candidate)
	tokenStale bool // the probe credential is expired or about to be
	// decisive is set when a refusal of the probe credential speaks for the
	// credential the plugin would present: it covers the object by its claims
	// (the plugin prefers such a credential), none of the candidates does, or
	// there is only one.
	decisive bool
}

// Cycle evaluates the given jobs (the whole queue; only idle jobs are
// checked), issues the network checks the rate limit allows, and in enforcing
// mode holds jobs whose inputs definitively fail.
func (c *Checker) Cycle(ctx context.Context, jobs []Job) {
	c.cycleMu.Lock()
	defer c.cycleMu.Unlock()

	cfg := c.Config()
	now := c.now()
	if cfg.Mode == ModeOff {
		return
	}

	// Jobs of interest, and the bookkeeping for jobs that left the queue.
	present := make(map[JobID]bool, len(jobs))
	var work []jobInput
	for i := range jobs {
		j := &jobs[i]
		present[j.ID] = true
		if j.Status != jobStatusIdle || strings.HasPrefix(j.LastHoldReason, HoldReasonPrefix) {
			continue
		}
		c.mu.Lock()
		alreadyHeld := c.held[j.ID]
		c.mu.Unlock()
		if alreadyHeld {
			continue
		}
		for _, in := range j.inputs() {
			work = append(work, jobInput{job: j, in: in})
		}
	}
	c.mu.Lock()
	for id := range c.held {
		if !present[id] {
			delete(c.held, id)
		}
	}
	for id := range c.announced {
		if !present[id] {
			delete(c.announced, id)
		}
	}
	c.mu.Unlock()
	c.expire(now)

	// Director lookups: one per object URL.
	c.refreshDirector(ctx, work, cfg)

	// Credentials and probes: one probe per (object URL, credential identity).
	// Jobs of one owner with the same credentials and the same input share a
	// plan, so a large cluster costs one credential evaluation, not one per job.
	plans := make([]authPlan, len(work))
	credCache := map[string]credLoad{}
	planCache := map[string]authPlan{}
	for i, w := range work {
		e := c.dirCache[w.in.Key]
		if e == nil || e.res.outcome != outcomeRedirect {
			continue
		}
		pk := w.job.Owner + "\x00" + w.job.OAuthServices + "\x00" + w.in.Key + "\x00" + w.in.TokenName
		p, ok := planCache[pk]
		if !ok {
			p = c.planAuth(w, e.res.namespace, credCache, now)
			planCache[pk] = p
		}
		plans[i] = p
	}
	if cfg.Probe {
		c.refreshProbes(ctx, work, plans)
	}

	// Verdicts.
	verdicts := map[JobID]JobVerdict{}
	byURL := map[string]URLState{}
	counts := Stats{InputStates: map[State]int{}}
	for i, w := range work {
		iv, raw := c.evaluate(w, plans[i], cfg)
		counts.InputStates[iv.State]++
		v := verdicts[w.job.ID]
		v.Job = w.job.ID
		v.EvaluatedAt = now
		v.Inputs = append(v.Inputs, iv)
		if iv.Holdable && v.HoldReason == "" {
			v.HoldReason = holdReason(w, iv)
		}
		verdicts[w.job.ID] = v
		if cur, ok := byURL[w.in.Key]; !ok || raw.State.Severity() > cur.State.Severity() {
			byURL[w.in.Key] = raw
		}
	}

	var holdable []JobVerdict
	for id, v := range verdicts {
		v.Ready = readiness(v.Inputs)
		verdicts[id] = v
		counts.JobsEvaluated++
		switch v.Ready {
		case Ready:
			counts.JobsReady++
		case NotReady:
			counts.JobsNotReady++
			holdable = append(holdable, v)
			if firstHoldable(v.Inputs).State == StateNotFound {
				counts.WouldHoldNotFound++
			} else {
				counts.WouldHoldDenied++
			}
		default:
			counts.JobsUnknown++
		}
	}
	sort.Slice(holdable, func(a, b int) bool { return lessJob(holdable[a].Job, holdable[b].Job) })

	c.mu.Lock()
	c.verdicts = verdicts
	c.byURL = byURL
	c.stats.LastCycle = now
	c.stats.JobsEvaluated = counts.JobsEvaluated
	c.stats.JobsReady = counts.JobsReady
	c.stats.JobsNotReady = counts.JobsNotReady
	c.stats.JobsUnknown = counts.JobsUnknown
	c.stats.InputStates = counts.InputStates
	c.stats.WouldHoldNotFound = counts.WouldHoldNotFound
	c.stats.WouldHoldDenied = counts.WouldHoldDenied
	c.mu.Unlock()

	if cfg.Mode == ModeEnforcing {
		c.hold(ctx, holdable, cfg)
	} else {
		c.announce(holdable)
	}
}

// expire drops cache entries past their lifetime.
func (c *Checker) expire(now time.Time) {
	for k, e := range c.dirCache {
		if !now.Before(e.expires) {
			delete(c.dirCache, k)
		}
	}
	for k, e := range c.probeCache {
		if !now.Before(e.expires) {
			delete(c.probeCache, k)
		}
	}
}

// staleFor reports whether a not-found observed at at cannot be applied to a
// job submitted at qdate: only jobs submitted strictly before the observation
// (in whole seconds, QDate's resolution) are covered by it.
func staleFor(at, qdate time.Time) bool {
	return qdate.IsZero() || qdate.Unix() >= at.Unix()
}

// refreshDirector runs the director lookups the cycle needs, most-referenced
// URLs first, as far as the rate limit allows.
func (c *Checker) refreshDirector(ctx context.Context, work []jobInput, cfg Config) {
	type need struct {
		in   InputURL
		jobs int
	}
	needs := map[string]*need{}
	for _, w := range work {
		e := c.dirCache[w.in.Key]
		refresh := e == nil || (e.res.outcome == outcomeNotFound && staleFor(e.at, w.job.QDate) && !w.job.QDate.IsZero())
		if !refresh {
			continue
		}
		n := needs[w.in.Key]
		if n == nil {
			n = &need{in: w.in}
			needs[w.in.Key] = n
		}
		n.jobs++
	}
	order := make([]*need, 0, len(needs))
	for _, n := range needs {
		order = append(order, n)
	}
	sort.Slice(order, func(a, b int) bool {
		if order[a].jobs != order[b].jobs {
			return order[a].jobs > order[b].jobs
		}
		return order[a].in.Key < order[b].in.Key
	})

	for _, n := range order {
		if ctx.Err() != nil {
			return
		}
		if res, ok := c.prober.precheck(n.in); !ok {
			now := c.now()
			c.debugf("director lookup %s skipped: %s", n.in.Key, res.detail)
			c.dirCache[n.in.Key] = &dirEntry{res: res, at: now, expires: now.Add(cfg.TTL)}
			continue
		}
		if !c.allow() {
			c.bump(func(s *Stats) { s.RateLimitedTotal++ })
			continue
		}
		start := c.now()
		res := c.prober.lookup(ctx, n.in, start)
		ttl := cfg.TTL
		if res.outcome == outcomeTransient {
			ttl = cfg.RetryAfter
			c.bump(func(s *Stats) { s.TransientTotal++ })
		}
		c.bump(func(s *Stats) { s.DirectorQueriesTotal++ })
		c.debugf("director lookup %s: %s", n.in.Key, describeDirector(res))
		c.dirCache[n.in.Key] = &dirEntry{res: res, at: start, expires: start.Add(ttl)}
	}
}

// credLoad caches one owner's credentials for the cycle.
type credLoad struct {
	creds []Credential
	err   error
}

// planAuth decides which credential the plugin would present for a job input
// and whether it can read the object, judging by its claims.
func (c *Checker) planAuth(w jobInput, ns NamespaceInfo, cache map[string]credLoad, now time.Time) authPlan {
	if !ns.RequireToken {
		return authPlan{static: coverYes, usable: true}
	}
	p := authPlan{protected: true}
	if c.creds == nil {
		p.static, p.detail = coverUnknown, "credential lookup is not configured"
		return p
	}
	services := ParseServices(w.job.OAuthServices)
	key := w.job.Owner + "\x00" + strings.Join(services, ",")
	load, ok := cache[key]
	if !ok {
		load.creds, load.err = c.creds.Credentials(w.job.Owner, services)
		cache[key] = load
	}
	if load.err != nil {
		p.static, p.detail = coverUnknown, "credentials unreadable: "+load.err.Error()
		return p
	}
	cands := selectCredentials(load.creds, w.in.TokenName)
	// The plugin tries scitokens first, then the rest in name order.
	sort.SliceStable(cands, func(a, b int) bool {
		if (cands[a].Service == "scitokens") != (cands[b].Service == "scitokens") {
			return cands[a].Service == "scitokens"
		}
		return cands[a].Service < cands[b].Service
	})
	if len(cands) == 0 {
		p.static, p.detail = coverUnknown, "the job has no credential for a namespace that requires one"
		return p
	}
	names := make([]string, len(cands))
	for i, cd := range cands {
		names[i] = cd.Service
	}
	p.credID = w.job.Owner + "|" + strings.Join(names, ",")

	anyUnknown := false
	var noDetail string
	var covering, fallback *Credential
	var coveringClaims, fallbackClaims tokenClaims
	for i := range cands {
		claims, err := parseTokenClaims(cands[i].Token)
		if err != nil {
			anyUnknown = true
			continue
		}
		cov, detail := tokenCovers(claims, ns, w.in.Path)
		switch cov {
		case coverYes:
			// Prefer an unexpired covering credential, as the plugin does.
			if covering == nil || (coveringClaims.expiredBy(now, expirySlack) && !claims.expiredBy(now, expirySlack)) {
				covering, coveringClaims = &cands[i], claims
			}
		case coverNo:
			if noDetail == "" {
				noDetail = detail
			}
		default:
			anyUnknown = true
		}
		if fallback == nil {
			fallback, fallbackClaims = &cands[i], claims
		}
	}

	switch {
	case covering != nil:
		p.static = coverYes
		p.token = covering.Token
		p.tokenStale = coveringClaims.expiredBy(now, expirySlack)
	case anyUnknown:
		p.static, p.detail = coverUnknown, "a credential's claims could not be evaluated"
		if fallback != nil {
			p.token = fallback.Token
			p.tokenStale = fallbackClaims.expiredBy(now, expirySlack)
		}
	default:
		p.static, p.detail = coverNo, noDetail
		if fallback != nil {
			p.token = fallback.Token
			p.tokenStale = fallbackClaims.expiredBy(now, expirySlack)
		}
	}
	p.usable = p.token != "" && !p.tokenStale
	p.decisive = p.static != coverUnknown || len(cands) == 1
	return p
}

// refreshProbes runs the probes the cycle needs, one per (URL, credential
// identity), as far as the rate limit allows.
func (c *Checker) refreshProbes(ctx context.Context, work []jobInput, plans []authPlan) {
	type need struct {
		key      probeKey
		location string
		token    string
		jobs     int
	}
	needs := map[probeKey]*need{}
	for i, w := range work {
		p := plans[i]
		e := c.dirCache[w.in.Key]
		if e == nil || e.res.outcome != outcomeRedirect || !p.usable {
			continue
		}
		k := probeKey{url: w.in.Key, credID: p.credID}
		pe := c.probeCache[k]
		refresh := pe == nil || (pe.res.outcome == outcomeNotFound && staleFor(pe.at, w.job.QDate) && !w.job.QDate.IsZero())
		if !refresh {
			continue
		}
		n := needs[k]
		if n == nil {
			n = &need{key: k, location: e.res.location, token: p.token}
			needs[k] = n
		}
		n.jobs++
	}
	order := make([]*need, 0, len(needs))
	for _, n := range needs {
		order = append(order, n)
	}
	sort.Slice(order, func(a, b int) bool {
		if order[a].jobs != order[b].jobs {
			return order[a].jobs > order[b].jobs
		}
		if order[a].key.url != order[b].key.url {
			return order[a].key.url < order[b].key.url
		}
		return order[a].key.credID < order[b].key.credID
	})

	cfg := c.Config()
	for _, n := range order {
		if ctx.Err() != nil {
			return
		}
		if !c.allow() {
			c.bump(func(s *Stats) { s.RateLimitedTotal++ })
			continue
		}
		start := c.now()
		res := c.prober.probe(ctx, n.location, n.token)
		ttl := cfg.TTL
		if res.outcome == outcomeTransient {
			ttl = cfg.RetryAfter
			c.bump(func(s *Stats) { s.TransientTotal++ })
		}
		c.bump(func(s *Stats) { s.ProbesTotal++ })
		c.debugf("probe %s (credential %s): status %d %s", n.key.url, credLabel(n.key.credID), res.status, res.detail)
		c.probeCache[n.key] = &probeEntry{res: res, at: start, expires: start.Add(ttl)}
	}
}

// evaluate turns the cached observations into a verdict for one job input.
// raw is the same verdict without the submission-time rule, for URL-level
// reporting.
func (c *Checker) evaluate(w jobInput, p authPlan, cfg Config) (iv InputVerdict, raw URLState) {
	iv.URL = w.in.Key
	defer func() {
		if raw.State == "" {
			raw = URLState{State: iv.State, Detail: iv.Detail, CheckedAt: iv.CheckedAt}
		}
	}()

	e := c.dirCache[w.in.Key]
	if e == nil {
		iv.State, iv.Detail = StatePending, "director lookup not yet made (rate limited)"
		return iv, raw
	}
	iv.CheckedAt = e.at
	switch e.res.outcome {
	case outcomeTransient:
		iv.State, iv.Detail = StateError, e.res.detail
		return iv, raw
	case outcomeUndecidable:
		iv.State, iv.Detail = StateUnknown, e.res.detail
		return iv, raw
	case outcomeNotFound:
		raw = URLState{State: StateNotFound, Detail: e.res.detail, CheckedAt: e.at}
		return notFoundVerdict(iv, w, e.at, e.res.detail), raw
	}

	// The director redirected.
	if cfg.Probe && p.usable {
		pe := c.probeCache[probeKey{url: w.in.Key, credID: p.credID}]
		if pe == nil {
			iv.State, iv.Detail = StatePending, "object read not yet made (rate limited)"
			return iv, raw
		}
		iv.CheckedAt = pe.at
		switch pe.res.outcome {
		case outcomeOK:
			iv.State = StateOK
		case outcomeNotFound:
			raw = URLState{State: StateNotFound, Detail: pe.res.detail, CheckedAt: pe.at}
			iv = notFoundVerdict(iv, w, pe.at, pe.res.detail)
		case outcomeDenied:
			switch {
			case p.protected && p.decisive:
				iv.State, iv.Holdable = StateDenied, true
				iv.Detail = pe.res.detail + " for the job's credential"
				if p.static == coverNo && p.detail != "" {
					iv.Detail += " (" + p.detail + ")"
				}
			case p.protected:
				iv.State, iv.Detail = StateUnknown, pe.res.detail+" for one of the job's credentials; the plugin may present another"
			default:
				iv.State, iv.Detail = StateUnknown, pe.res.detail+" for an anonymous read of a public namespace"
			}
		case outcomeUndecidable:
			iv.State, iv.Detail = StateUnknown, pe.res.detail
		default:
			iv.State, iv.Detail = StateError, pe.res.detail
		}
		return iv, raw
	}

	// No probe: only the claims can speak.
	switch {
	case p.protected && p.static == coverNo && (!cfg.Probe || p.tokenStale):
		iv.State, iv.Holdable, iv.Detail = StateDenied, true, p.detail
	case p.protected && p.static == coverUnknown:
		iv.State, iv.Detail = StateUnknown, p.detail
	case p.protected && p.tokenStale:
		iv.State, iv.Detail = StateUnknown, "the job's credential is expired; existence not verified until it is refreshed"
	default:
		iv.State, iv.Detail = StateUnknown, "existence not verified (object reads disabled)"
	}
	return iv, raw
}

// notFoundVerdict applies the submission-time rule to a not-found observed at
// at: it holds only for jobs submitted before the observation.
func notFoundVerdict(iv InputVerdict, w jobInput, at time.Time, detail string) InputVerdict {
	iv.CheckedAt = at
	if w.job.QDate.IsZero() {
		iv.State, iv.Detail = StateUnknown, "object not found, but the job has no QDate"
		return iv
	}
	if staleFor(at, w.job.QDate) {
		iv.State, iv.Detail = StatePending, "object not found before this job was submitted; rechecking"
		return iv
	}
	iv.State, iv.Holdable, iv.Detail = StateNotFound, true, detail
	return iv
}

func readiness(inputs []InputVerdict) Readiness {
	allOK := true
	for _, iv := range inputs {
		if iv.Holdable {
			return NotReady
		}
		if iv.State != StateOK {
			allOK = false
		}
	}
	if allOK {
		return Ready
	}
	return ReadinessUnknown
}

func firstHoldable(inputs []InputVerdict) InputVerdict {
	for _, iv := range inputs {
		if iv.Holdable {
			return iv
		}
	}
	return InputVerdict{}
}

// holdReason is the HoldReason for a job held over input iv.
func holdReason(w jobInput, iv InputVerdict) string {
	if iv.State == StateNotFound {
		return fmt.Sprintf("%s input %s does not exist (checked %s, job submitted %s)",
			HoldReasonPrefix, iv.URL, iv.CheckedAt.UTC().Format(time.RFC3339), w.job.QDate.UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("%s the job's credentials cannot read input %s: %s (checked %s)",
		HoldReasonPrefix, iv.URL, iv.Detail, iv.CheckedAt.UTC().Format(time.RFC3339))
}

// hold puts up to HoldLimit jobs on hold, one schedd call per distinct reason.
func (c *Checker) hold(ctx context.Context, holdable []JobVerdict, cfg Config) {
	if len(holdable) == 0 {
		return
	}
	if c.holder == nil {
		c.infof("sandbox validation: %d job(s) should be held but no schedd is available to hold them", len(holdable))
		return
	}
	if cfg.HoldLimit > 0 && len(holdable) > cfg.HoldLimit {
		c.infof("sandbox validation: %d job(s) should be held; holding %d this cycle (hold limit)", len(holdable), cfg.HoldLimit)
		holdable = holdable[:cfg.HoldLimit]
	}

	byReason := map[string][]JobID{}
	var reasons []string
	for _, v := range holdable {
		if _, ok := byReason[v.HoldReason]; !ok {
			reasons = append(reasons, v.HoldReason)
		}
		byReason[v.HoldReason] = append(byReason[v.HoldReason], v.Job)
	}

	for _, reason := range reasons {
		ids := byReason[reason]
		constraint := HoldConstraint(ids)
		c.infof("sandbox validation: holding job(s) %s: %s", jobList(ids), reason)
		n, err := c.holder.HoldJobs(ctx, constraint, reason)
		if err != nil {
			c.bump(func(s *Stats) { s.HoldFailuresTotal++ })
			c.infof("sandbox validation: hold of job(s) %s failed: %v", jobList(ids), err)
			if !errors.Is(err, ErrNothingHeld) {
				continue
			}
		}
		c.mu.Lock()
		for _, id := range ids {
			c.held[id] = true
		}
		c.stats.HeldTotal += int64(n)
		c.mu.Unlock()
	}
}

// ErrNothingHeld is returned by a Holder when the schedd acted on no job (for
// example, every job had started running meanwhile). The jobs are not retried.
var ErrNothingHeld = errors.New("no job matched the hold constraint")

// announce logs, once per job and reason, the holds observing mode withholds.
func (c *Checker) announce(holdable []JobVerdict) {
	for _, v := range holdable {
		c.mu.Lock()
		prev := c.announced[v.Job]
		c.announced[v.Job] = v.HoldReason
		c.mu.Unlock()
		if prev != v.HoldReason {
			c.infof("sandbox validation (observing): would hold job %s: %s", v.Job, v.HoldReason)
		}
	}
}

// HoldConstraint selects exactly ids, and only while they are idle.
func HoldConstraint(ids []JobID) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprintf("(ClusterId == %d && ProcId == %d)", id.Cluster, id.Proc)
	}
	return "JobStatus == 1 && (" + strings.Join(parts, " || ") + ")"
}

func jobList(ids []JobID) string {
	const show = 10
	var b strings.Builder
	for i, id := range ids {
		if i == show {
			fmt.Fprintf(&b, " and %d more", len(ids)-show)
			break
		}
		if i > 0 {
			b.WriteString(" ")
		}
		b.WriteString(id.String())
	}
	return b.String()
}

func lessJob(a, b JobID) bool {
	if a.Cluster != b.Cluster {
		return a.Cluster < b.Cluster
	}
	return a.Proc < b.Proc
}

// credLabel names a credential identity in a debug line: owner and service
// names, never contents.
func credLabel(credID string) string {
	if credID == "" {
		return "none"
	}
	return credID
}

func describeDirector(r directorResult) string {
	switch r.outcome {
	case outcomeRedirect:
		return fmt.Sprintf("redirect, namespace %s require-token=%v issuers=%v", r.namespace.Namespace, r.namespace.RequireToken, r.namespace.Issuers)
	case outcomeNotFound:
		return "not found: " + r.detail + withDebug(r.debug)
	case outcomeUndecidable:
		return "not checkable: " + r.detail + withDebug(r.debug)
	default:
		return "transient: " + r.detail + withDebug(r.debug)
	}
}

func withDebug(msg string) string {
	if msg == "" {
		return ""
	}
	return "; director said " + msg
}

func (c *Checker) bump(f func(*Stats)) {
	c.mu.Lock()
	f(&c.stats)
	c.mu.Unlock()
}

func (c *Checker) infof(format string, args ...any) {
	if c.log != nil {
		c.log.Infof(format, args...)
	}
}

func (c *Checker) debugf(format string, args ...any) {
	if c.log != nil {
		c.log.Debugf(format, args...)
	}
}
