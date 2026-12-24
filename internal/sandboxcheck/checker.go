package sandboxcheck

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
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
// read, because a refusal could then be the expiry rather than the scopes.
const expirySlack = time.Minute

// maxStreak bounds the observation times kept per (URL, credential). Dropping
// the oldest only makes a confirmation later.
const maxStreak = 16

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

// signature identifies the inputs a verdict was made for.
func (j Job) signature() string {
	return j.TransferInput + "\x00" + j.ContainerImage
}

// State is the validation state of one input.
type State string

const (
	// StateOK: the object exists and the job's credential (if one is needed)
	// read it.
	StateOK State = "ok"
	// StateNotFound: every origin answered 404, confirmed.
	StateNotFound State = "not-found"
	// StateDenied: every origin refused the job's credential, confirmed.
	StateDenied State = "denied"
	// StateError: the last check failed transiently; it is retried.
	StateError State = "error"
	// StatePending: not checked yet, or a negative observation awaits
	// confirmation.
	StatePending State = "pending"
	// StateUnknown: the checker cannot decide.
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
	// Detail explains a non-OK state in fixed text. It never contains
	// credential contents or text from a server.
	Detail string
	// CheckedAt is when the deciding observation started (zero if none). For
	// a not-found or denied verdict, the first of the two observations.
	CheckedAt time.Time
	// ConfirmedAt is when the confirming observation started (not-found and
	// denied only).
	ConfirmedAt time.Time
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
// it ignores the submission-time and confirmation rules: an object every
// origin reported missing reads not-found here at once.
//
// In a namespace that requires a token, a result is about the credential
// presented as much as the object. Such a result is the URL's state only when
// no job's read of the URL returned data in the cycle, and its Detail then
// says so: one owner's refused credential is not reported against an object
// another owner's credential read.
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
	// RequestRate bounds outbound requests (director lookups and origin
	// reads), per second, across all jobs. Zero or less sends none.
	RequestRate float64
	// Probe enables the 1-byte reads from origins. Without them nothing is
	// held.
	Probe bool
	// TTL is how long a result is reused.
	TTL time.Duration
	// RetryAfter is how long a transient failure is remembered before the
	// check is repeated.
	RetryAfter time.Duration
	// ConfirmDelay is the least time between the two consistent observations
	// a hold needs.
	ConfirmDelay time.Duration
	// HoldLimit caps the jobs held per cycle.
	HoldLimit int
	// EnforceUsers limits enforcing mode's holds to jobs of these Owners;
	// empty means every owner. Other jobs are checked and reported as in
	// observing mode.
	EnforceUsers []string
}

// Enforces reports whether a job of owner is held when its inputs fail: the
// mode is enforcing and EnforceUsers is empty or lists owner.
func (c Config) Enforces(owner string) bool {
	if c.Mode != ModeEnforcing {
		return false
	}
	return len(c.EnforceUsers) == 0 || slices.Contains(c.EnforceUsers, owner)
}

// DefaultConfig is the configuration's defaults.
func DefaultConfig() Config {
	return Config{
		Mode:         ModeObserving,
		RequestRate:  1,
		Probe:        true,
		TTL:          10 * time.Minute,
		RetryAfter:   time.Minute,
		ConfirmDelay: 5 * time.Minute,
		HoldLimit:    100,
	}
}

// burstFor sizes the token bucket: ten seconds of requests, and at least one
// read of every origin the director can list, so a full round can start.
func burstFor(r float64) int {
	b := int(r * 10)
	if b < maxOrigins {
		b = maxOrigins
	}
	return b
}

// TopOwners bounds Stats.WouldHoldTopOwners.
const TopOwners = 10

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
	// Last cycle: distinct owners of those jobs, and the TopOwners owners
	// with the most of them.
	WouldHoldOwners    int
	WouldHoldTopOwners []OwnerCount
	// Last cycle: jobs that justify a hold and were not held because
	// EnforceUsers does not list their owner (enforcing mode only).
	NotEnforcedJobs int
	// Cumulative since start, counting each job once per verdict (reason and
	// input), however many cycles it lasts.
	WouldHoldNotFoundTotal int64
	WouldHoldDeniedTotal   int64
	NotEnforcedTotal       int64
	// Cumulative since start: jobs the schedd held, by reason.
	HeldNotFoundTotal int64
	HeldDeniedTotal   int64
	// Cumulative since start.
	HeldTotal            int64
	HoldFailuresTotal    int64
	DirectorQueriesTotal int64
	ProbesTotal          int64
	RateLimitedTotal     int64
	TransientTotal       int64
	// RecentHolds are the last hold calls, newest first, at most
	// maxRecentHolds.
	RecentHolds []HoldRecord
}

// OwnerCount is one owner's jobs that justify a hold, by reason.
type OwnerCount struct {
	Owner    string
	Jobs     int
	NotFound int
	Denied   int
}

// HoldRecord is one hold call: the jobs asked for under one reason.
type HoldRecord struct {
	At time.Time
	// Jobs are the jobs asked for, at most maxRecordedJobs of them;
	// JobCount is how many there were.
	Jobs     []JobID
	JobCount int
	// Held is how many the schedd held.
	Held   int
	Reason string
	// Failure is the category of a failed call (see HoldFailure); empty
	// when it succeeded. The error's own text goes to the log only.
	Failure string
}

const (
	maxRecentHolds  = 20
	maxRecordedJobs = 20
)

// Checker validates job inputs. Cycle runs the checks; the query methods and
// SetConfig/SetSources are safe to call concurrently with it and do not wait
// for it.
type Checker struct {
	cycleMu sync.Mutex // serializes Cycle; guards the fields below

	prober   *Prober
	creds    CredentialSource
	srcGen   uint64
	dirCache map[string]*dirEntry
	rounds   map[probeKey]*roundEntry

	holder Holder
	log    Logger
	now    func() time.Time

	mu         sync.Mutex // guards the fields below
	nextProber *Prober
	nextCreds  CredentialSource
	nextGen    uint64
	cfg        Config
	limiter    *rate.Limiter
	verdicts   map[JobID]JobVerdict
	departed   map[JobID]departedVerdict // see LastIdleVerdict
	byURL      map[string]URLState
	held       map[JobID]string // job -> signature of the inputs it was held for
	// seen holds, per job, the would-hold verdicts already counted and logged.
	seen  map[JobID]map[string]bool
	stats Stats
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

// roundEntry is the latest round of origin reads for one (URL, credential).
type roundEntry struct {
	outcome outcome
	detail  string
	at      time.Time
	// streak holds the start times of the consecutive rounds that ended in
	// this same not-found or denied outcome, oldest first.
	streak  []time.Time
	nextDue time.Time
}

// New builds a Checker. creds may be nil (protected namespaces are then
// undecidable); holder may be nil outside enforcing mode.
func New(cfg Config, prober *Prober, creds CredentialSource, holder Holder, log Logger) *Checker {
	c := &Checker{
		prober:     prober,
		creds:      creds,
		nextProber: prober,
		nextCreds:  creds,
		holder:     holder,
		log:        log,
		now:        time.Now,
		limiter:    rate.NewLimiter(rate.Limit(cfg.RequestRate), burstFor(cfg.RequestRate)),
		dirCache:   map[string]*dirEntry{},
		rounds:     map[probeKey]*roundEntry{},
		cfg:        cfg,
		verdicts:   map[JobID]JobVerdict{},
		byURL:      map[string]URLState{},
		held:       map[JobID]string{},
		seen:       map[JobID]map[string]bool{},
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
		c.departed = nil
		c.byURL = map[string]URLState{}
	}
}

// SetSources replaces the prober and credential source, for a
// reconfiguration that changes the discovery URL, federations or credential
// directory. It returns at once; the next cycle starts with the new sources
// and empty caches, since the old ones were filled through the old sources.
func (c *Checker) SetSources(prober *Prober, creds CredentialSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextProber = prober
	c.nextCreds = creds
	c.nextGen++
}

// pickUpSources installs sources set since the last cycle. Caller holds
// cycleMu.
func (c *Checker) pickUpSources() {
	c.mu.Lock()
	prober, creds, gen := c.nextProber, c.nextCreds, c.nextGen
	c.mu.Unlock()
	if gen == c.srcGen {
		return
	}
	c.prober, c.creds, c.srcGen = prober, creds, gen
	c.dirCache = map[string]*dirEntry{}
	c.rounds = map[probeKey]*roundEntry{}
}

// allowN takes n requests from the token bucket, all or none.
func (c *Checker) allowN(n int) bool {
	c.mu.Lock()
	l, r := c.limiter, c.cfg.RequestRate
	c.mu.Unlock()
	if r <= 0 {
		return false
	}
	return l.AllowN(time.Now(), n)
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
	s.WouldHoldTopOwners = slices.Clone(c.stats.WouldHoldTopOwners)
	s.InputStates = make(map[State]int, len(c.stats.InputStates))
	for k, v := range c.stats.InputStates {
		s.InputStates[k] = v
	}
	s.RecentHolds = slices.Clone(c.stats.RecentHolds)
	return s
}

// recordHold adds a hold call to RecentHolds. Caller holds c.mu.
func (c *Checker) recordHold(ids []JobID, reason string, held int, err error) {
	rec := HoldRecord{At: c.now(), JobCount: len(ids), Held: held, Reason: reason,
		Jobs: slices.Clone(ids[:min(len(ids), maxRecordedJobs)])}
	if err != nil {
		rec.Failure = HoldFailure(err)
	}
	c.stats.RecentHolds = append([]HoldRecord{rec}, c.stats.RecentHolds...)
	if len(c.stats.RecentHolds) > maxRecentHolds {
		c.stats.RecentHolds = c.stats.RecentHolds[:maxRecentHolds]
	}
}

// jobInput pairs a job with one of its inputs.
type jobInput struct {
	job *Job
	in  InputURL
}

// authPlan is what the checker decided about presenting a credential for one
// job input.
type authPlan struct {
	credID string
	token  string // to present; empty for public namespaces
	static coverage
	// detail explains why no read can be made (fixed text).
	detail string
	// claimDetail is the claims evaluation, for the debug log only.
	claimDetail string
	usable      bool // a read can be made (public, or an unexpired credential)
	// notFoundDecisive: a 404 to this read is about the object -- the
	// namespace is public, or the credential's claims cover the object.
	notFoundDecisive bool
	// credBound: the namespace requires a token, so results depend on the
	// credential presented.
	credBound bool
	// denialDecisive: a refusal of this read speaks for the credential the
	// plugin presents, and the claims agree it cannot read the object. Only
	// when the job has exactly one credential and the URL names none: the
	// plugin then presents that one, and with several it picks by its own
	// acceptability test.
	denialDecisive bool
}

// Cycle evaluates the given jobs (the whole queue; only idle jobs are
// checked), issues the network checks the rate limit allows, and in enforcing
// mode holds jobs whose inputs definitively fail.
func (c *Checker) Cycle(ctx context.Context, jobs []Job) {
	c.cycleMu.Lock()
	defer c.cycleMu.Unlock()
	c.pickUpSources()

	cfg := c.Config()
	now := c.now()
	if cfg.Mode == ModeOff {
		return
	}

	// Jobs of interest, and the bookkeeping for jobs that left the queue.
	present := make(map[JobID]bool, len(jobs))
	byID := make(map[JobID]*Job, len(jobs))
	var work []jobInput
	for i := range jobs {
		j := &jobs[i]
		present[j.ID] = true
		byID[j.ID] = j
		if j.Status != jobStatusIdle || strings.HasPrefix(j.LastHoldReason, HoldReasonPrefix) {
			continue
		}
		c.mu.Lock()
		sig, alreadyHeld := c.held[j.ID]
		c.mu.Unlock()
		if alreadyHeld && sig == j.signature() {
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
	for id := range c.seen {
		if !present[id] {
			delete(c.seen, id)
		}
	}
	c.mu.Unlock()
	c.expire(now, cfg)

	// Director lookups: one per object URL.
	c.refreshDirector(ctx, work, cfg)

	// Credentials and origin reads: one round per (object URL, credential
	// identity). Jobs of one owner with the same credentials and the same
	// input share a plan, so a large cluster costs one credential evaluation.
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
		c.refreshRounds(ctx, work, plans, cfg, now)
	}

	// Verdicts.
	verdicts := map[JobID]JobVerdict{}
	urls := map[string]*urlAgg{}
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
		a := urls[w.in.Key]
		if a == nil {
			a = &urlAgg{}
			urls[w.in.Key] = a
		}
		a.add(raw, plans[i].credBound)
	}
	byURL := make(map[string]URLState, len(urls))
	for k, a := range urls {
		byURL[k] = a.state()
	}

	var holdable []JobVerdict
	owners := map[string]*OwnerCount{}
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
			owner := byID[id].Owner
			oc := owners[owner]
			if oc == nil {
				oc = &OwnerCount{Owner: owner}
				owners[owner] = oc
			}
			oc.Jobs++
			if firstHoldable(v.Inputs).State == StateNotFound {
				counts.WouldHoldNotFound++
				oc.NotFound++
			} else {
				counts.WouldHoldDenied++
				oc.Denied++
			}
		default:
			counts.JobsUnknown++
		}
	}
	sort.Slice(holdable, func(a, b int) bool { return lessJob(holdable[a].Job, holdable[b].Job) })

	// Jobs to hold, and the would-hold verdicts seen for the first time.
	var toHold []JobVerdict
	for _, v := range holdable {
		owner := byID[v.Job].Owner
		enforced := cfg.Enforces(owner)
		if enforced {
			toHold = append(toHold, v)
		} else if cfg.Mode == ModeEnforcing {
			counts.NotEnforcedJobs++
		}
		c.noteWouldHold(v, owner, enforced, cfg)
	}

	c.mu.Lock()
	c.retainDeparted(verdicts, present, now)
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
	c.stats.WouldHoldOwners = len(owners)
	c.stats.WouldHoldTopOwners = topOwners(owners, TopOwners)
	c.stats.NotEnforcedJobs = counts.NotEnforcedJobs
	c.mu.Unlock()

	if cfg.Mode == ModeEnforcing {
		c.hold(ctx, toHold, byID, cfg)
	}
}

// topOwners returns the n owners with the most jobs, ties by name.
func topOwners(owners map[string]*OwnerCount, n int) []OwnerCount {
	out := make([]OwnerCount, 0, len(owners))
	for _, oc := range owners {
		out = append(out, *oc)
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].Jobs != out[b].Jobs {
			return out[a].Jobs > out[b].Jobs
		}
		return out[a].Owner < out[b].Owner
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// urlAgg combines one cycle's results for an object URL into its URLState.
type urlAgg struct {
	read    bool // some job's read returned data
	object  URLState
	hasObj  bool
	cred    URLState
	hasCred bool
}

// add records one job input's URL-level result; credBound marks a result that
// depends on the job's credential.
func (a *urlAgg) add(raw URLState, credBound bool) {
	if raw.State == StateOK {
		a.read = true
	}
	if credBound && raw.State != StateOK {
		if !a.hasCred || raw.State.Severity() > a.cred.State.Severity() {
			a.cred, a.hasCred = raw, true
		}
		return
	}
	if !a.hasObj || raw.State.Severity() > a.object.State.Severity() {
		a.object, a.hasObj = raw, true
	}
}

// state is the URL's state: the worst result about the object, and a
// credential-bound one only when no job's read returned data.
func (a *urlAgg) state() URLState {
	if !a.hasCred || a.read || (a.hasObj && a.object.State.Severity() >= a.cred.State.Severity()) {
		return a.object
	}
	st := a.cred
	if st.Detail != "" {
		st.Detail += "; no job's credential read it this cycle"
	}
	return st
}

// expire drops director results past their lifetime, and rounds old enough
// that no confirmation could still use them.
func (c *Checker) expire(now time.Time, cfg Config) {
	for k, e := range c.dirCache {
		if !now.Before(e.expires) {
			delete(c.dirCache, k)
		}
	}
	keep := 2*max(cfg.TTL, cfg.ConfirmDelay) + cfg.RetryAfter
	for k, r := range c.rounds {
		if now.Sub(r.at) > keep {
			delete(c.rounds, k)
		}
	}
}

// firstAfter returns the first observation in streak made after qdate (in
// whole seconds, QDate's resolution).
func firstAfter(streak []time.Time, qdate time.Time) (time.Time, bool) {
	for _, t := range streak {
		if t.Unix() > qdate.Unix() {
			return t, true
		}
	}
	return time.Time{}, false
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
		if c.dirCache[w.in.Key] != nil {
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
		if !c.allowN(1) {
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

// planAuth decides which credential to present for a job input and what a
// refusal or a 404 of that read would mean.
//
// The Pelican plugin takes the first of the job's credentials that is valid
// and that it judges acceptable for the namespace, otherwise the first one it
// found. For a URL naming a credential it looks for a file without the .use
// suffix the starter writes, and on missing it walks every credential except
// scitokens.use. So which credential is presented is certain only when the
// job has one and the URL names none.
func (c *Checker) planAuth(w jobInput, ns NamespaceInfo, cache map[string]credLoad, now time.Time) authPlan {
	if !ns.RequireToken {
		return authPlan{static: coverYes, usable: true, notFoundDecisive: true}
	}
	p := authPlan{credBound: true}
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
		p.static, p.detail = coverUnknown, "the job's credentials could not be read"
		p.claimDetail = load.err.Error()
		return p
	}
	cands := append([]Credential(nil), load.creds...)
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

	allNo := true
	staleCovering := false
	var details []string
	var covering *Credential
	for i := range cands {
		claims, err := parseTokenClaims(cands[i].Token)
		if err != nil {
			allNo = false
			details = append(details, cands[i].Service+": unparsable")
			continue
		}
		cov, detail := tokenCovers(claims, ns, w.in.Path)
		if detail != "" {
			details = append(details, cands[i].Service+": "+detail)
		}
		if cov != coverNo {
			allNo = false
		}
		if cov == coverYes {
			if claims.expiredBy(now, expirySlack) {
				staleCovering = true
			} else if covering == nil {
				covering = &cands[i]
			}
		}
	}
	p.claimDetail = strings.Join(details, "; ")

	switch {
	case covering != nil:
		p.static, p.token, p.notFoundDecisive = coverYes, covering.Token, true
	case staleCovering:
		p.static, p.detail = coverYes, "the job's credential is expired or about to expire; rechecked after it is refreshed"
	default:
		p.static = coverUnknown
		if allNo {
			p.static = coverNo
		}
		claims, err := parseTokenClaims(cands[0].Token)
		if err == nil && claims.expiredBy(now, expirySlack) {
			p.detail = "the job's credential is expired or about to expire; rechecked after it is refreshed"
		} else {
			p.token = cands[0].Token
			p.denialDecisive = p.static == coverNo && len(cands) == 1 && w.in.TokenName == ""
		}
	}
	p.usable = p.token != ""
	return p
}

// roundDue reports whether a (URL, credential) needs a new round of origin
// reads for this job input: none yet, the last is due for renewal, or a
// negative observation needs one made after the job's submission or a
// confirmation ConfirmDelay after it.
func roundDue(r *roundEntry, w jobInput, p authPlan, cfg Config, now time.Time) bool {
	if r == nil || !now.Before(r.nextDue) {
		return true
	}
	decisive := (r.outcome == outcomeNotFound && p.notFoundDecisive) || (r.outcome == outcomeDenied && p.denialDecisive)
	if !decisive || w.job.QDate.IsZero() {
		return false
	}
	first, ok := firstAfter(r.streak, w.job.QDate)
	if !ok {
		return true
	}
	return r.at.Sub(first) < cfg.ConfirmDelay && !now.Before(first.Add(cfg.ConfirmDelay))
}

// refreshRounds runs the rounds of origin reads the cycle needs, one per
// (URL, credential identity), as far as the rate limit allows. A round reads
// every origin the director listed until one returns data; it takes one
// token per origin up front.
func (c *Checker) refreshRounds(ctx context.Context, work []jobInput, plans []authPlan, cfg Config, now time.Time) {
	type need struct {
		key     probeKey
		origins []string
		token   string
		claims  string
		jobs    int
	}
	needs := map[probeKey]*need{}
	for i, w := range work {
		p := plans[i]
		e := c.dirCache[w.in.Key]
		if e == nil || e.res.outcome != outcomeRedirect || !p.usable {
			continue
		}
		k := probeKey{url: w.in.Key, credID: p.credID}
		if !roundDue(c.rounds[k], w, p, cfg, now) {
			continue
		}
		n := needs[k]
		if n == nil {
			n = &need{key: k, origins: e.res.origins, token: p.token, claims: p.claimDetail}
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

	for _, n := range order {
		if ctx.Err() != nil {
			return
		}
		if !c.allowN(len(n.origins)) {
			c.bump(func(s *Stats) { s.RateLimitedTotal++ })
			continue
		}
		start := c.now()
		out, detail := c.runRound(ctx, n.key, n.origins, n.token)
		if e := c.dirCache[n.key.url]; e != nil && !e.res.complete && (out == outcomeNotFound || out == outcomeDenied) {
			out, detail = outcomeUndecidable, "the director's origin list may be incomplete"
		}
		if out == outcomeTransient {
			c.bump(func(s *Stats) { s.TransientTotal++ })
		}
		if n.claims != "" {
			c.debugf("round %s (credential %s): claims: %s", n.key.url, credLabel(n.key.credID), n.claims)
		}
		c.debugf("round %s (credential %s): %s", n.key.url, credLabel(n.key.credID), detail)
		c.recordRound(n.key, out, detail, start, cfg)
	}
}

// runRound reads one byte from each origin in turn, stopping at the first
// that returns data or that gives no answer.
func (c *Checker) runRound(ctx context.Context, k probeKey, origins []string, token string) (outcome, string) {
	notFound, denied := 0, 0
	for _, o := range origins {
		res := c.prober.probe(ctx, o, token)
		c.bump(func(s *Stats) { s.ProbesTotal++ })
		c.debugf("read %s from origin %s (credential %s): status %d %s", k.url, originHost(o), credLabel(k.credID), res.status, res.debug)
		switch res.outcome {
		case outcomeOK:
			return outcomeOK, "an origin returned data"
		case outcomeNotFound:
			notFound++
		case outcomeDenied:
			denied++
		case outcomeUndecidable:
			return outcomeUndecidable, res.detail
		default:
			return outcomeTransient, res.detail
		}
	}
	switch {
	case notFound == len(origins):
		return outcomeNotFound, fmt.Sprintf("every origin (%d) returned 404", len(origins))
	case denied == len(origins):
		return outcomeDenied, fmt.Sprintf("every origin (%d) refused the credential", len(origins))
	default:
		return outcomeUndecidable, "origins disagree (some 404, some 401/403)"
	}
}

// recordRound stores a round, extending the streak when it repeats the
// previous not-found or denied outcome.
func (c *Checker) recordRound(k probeKey, out outcome, detail string, start time.Time, cfg Config) {
	prev := c.rounds[k]
	r := &roundEntry{outcome: out, detail: detail, at: start, nextDue: start.Add(cfg.TTL)}
	if out == outcomeTransient {
		r.nextDue = start.Add(cfg.RetryAfter)
	}
	if out == outcomeNotFound || out == outcomeDenied {
		if prev != nil && prev.outcome == out {
			r.streak = append(r.streak, prev.streak...)
		}
		r.streak = append(r.streak, start)
		if len(r.streak) > maxStreak {
			r.streak = r.streak[len(r.streak)-maxStreak:]
		}
	}
	c.rounds[k] = r
}

// evaluate turns the cached observations into a verdict for one job input.
// raw is the URL-level state, without the submission-time and confirmation
// rules.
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
	case outcomeRedirect:
	default:
		iv.State, iv.Detail = StateUnknown, e.res.detail
		return iv, raw
	}

	if !cfg.Probe {
		iv.State, iv.Detail = StateUnknown, "not verified (origin reads disabled)"
		return iv, raw
	}
	if !p.usable {
		iv.State, iv.Detail = StateUnknown, p.detail
		return iv, raw
	}
	r := c.rounds[probeKey{url: w.in.Key, credID: p.credID}]
	if r == nil {
		iv.State, iv.Detail = StatePending, "origin read not yet made (rate limited)"
		return iv, raw
	}
	iv.CheckedAt = r.at
	switch r.outcome {
	case outcomeOK:
		iv.State = StateOK
	case outcomeTransient:
		iv.State, iv.Detail = StateError, r.detail
	case outcomeNotFound:
		raw = URLState{State: StateNotFound, Detail: r.detail, CheckedAt: r.at}
		if !p.notFoundDecisive {
			iv.State, iv.Detail = StateUnknown, r.detail+" to a credential whose scopes may not cover the object"
			return iv, raw
		}
		iv = confirmed(iv, w, r, StateNotFound, cfg)
	case outcomeDenied:
		raw = URLState{State: StateDenied, Detail: r.detail, CheckedAt: r.at}
		switch {
		case p.static == coverYes:
			iv.State, iv.Detail = StateUnknown, r.detail+", although its scopes cover the object (likely a server-side problem)"
		case !p.denialDecisive:
			iv.State, iv.Detail = StateUnknown, r.detail+"; the plugin may present another credential"
		default:
			iv = confirmed(iv, w, r, StateDenied, cfg)
		}
	default:
		iv.State, iv.Detail = StateUnknown, r.detail
	}
	return iv, raw
}

// confirmed applies the confirmation rule to a not-found or denied round: the
// verdict holds only with two consistent observations at least ConfirmDelay
// apart, the first made after the job was submitted.
func confirmed(iv InputVerdict, w jobInput, r *roundEntry, state State, cfg Config) InputVerdict {
	if w.job.QDate.IsZero() {
		iv.State, iv.Detail = StateUnknown, r.detail+", but the job has no QDate"
		return iv
	}
	first, ok := firstAfter(r.streak, w.job.QDate)
	if !ok {
		iv.State, iv.Detail = StatePending, r.detail+" before this job was submitted; rechecking"
		return iv
	}
	iv.CheckedAt = first
	if r.at.Sub(first) < cfg.ConfirmDelay {
		iv.State, iv.Detail = StatePending, r.detail+"; confirming"
		return iv
	}
	iv.State, iv.Holdable, iv.Detail, iv.ConfirmedAt = state, true, r.detail, r.at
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

// holdReason is the HoldReason for a job held over input iv. It holds only
// fixed text, the job's own URL and times.
func holdReason(w jobInput, iv InputVerdict) string {
	first := iv.CheckedAt.UTC().Format(time.RFC3339)
	second := iv.ConfirmedAt.UTC().Format(time.RFC3339)
	if iv.State == StateNotFound {
		return fmt.Sprintf("%s input %s does not exist (no origin had it at %s or at %s; job submitted %s)",
			HoldReasonPrefix, iv.URL, first, second, w.job.QDate.UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("%s the job's credential cannot read input %s (every origin refused it at %s and at %s, and its scopes do not cover the object)",
		HoldReasonPrefix, iv.URL, first, second)
}

// HoldTarget is a job to hold and the inputs it was checked with.
type HoldTarget struct {
	ID             JobID
	Owner          string
	TransferInput  string
	ContainerImage string
}

// hold puts up to HoldLimit jobs on hold, one schedd call per distinct reason.
func (c *Checker) hold(ctx context.Context, holdable []JobVerdict, jobs map[JobID]*Job, cfg Config) {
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

	byReason := map[string][]HoldTarget{}
	classes := map[string]State{}
	var reasons []string
	for _, v := range holdable {
		j := jobs[v.Job]
		if j == nil {
			continue
		}
		if _, ok := byReason[v.HoldReason]; !ok {
			reasons = append(reasons, v.HoldReason)
			classes[v.HoldReason] = firstHoldable(v.Inputs).State
		}
		byReason[v.HoldReason] = append(byReason[v.HoldReason], HoldTarget{ID: j.ID, Owner: j.Owner, TransferInput: j.TransferInput, ContainerImage: j.ContainerImage})
	}

	for _, reason := range reasons {
		targets := byReason[reason]
		ids := make([]JobID, len(targets))
		for i, t := range targets {
			ids[i] = t.ID
		}
		c.infof("sandbox validation: holding job(s) %s: %s", jobList(ids), reason)
		n, err := c.holder.HoldJobs(ctx, HoldConstraint(targets), reason)
		c.mu.Lock()
		c.recordHold(ids, reason, n, err)
		c.mu.Unlock()
		if err != nil {
			c.bump(func(s *Stats) { s.HoldFailuresTotal++ })
			c.infof("sandbox validation: hold of job(s) %s failed: %v", jobList(ids), err)
			if !errors.Is(err, ErrNothingHeld) {
				continue
			}
		}
		c.mu.Lock()
		for _, t := range targets {
			// A job that did not match (its inputs changed, or it started)
			// is skipped only while its inputs are the ones checked.
			c.held[t.ID] = t.TransferInput + "\x00" + t.ContainerImage
		}
		c.stats.HeldTotal += int64(n)
		if classes[reason] == StateNotFound {
			c.stats.HeldNotFoundTotal += int64(n)
		} else {
			c.stats.HeldDeniedTotal += int64(n)
		}
		c.mu.Unlock()
	}
}

// ErrNothingHeld is returned by a Holder when the schedd acted on no job (for
// example, every job had started running or had its inputs edited
// meanwhile). The jobs are not retried with the same inputs.
var ErrNothingHeld = errors.New("no job matched the hold constraint")

// ErrLocateSchedd is returned by a Holder that could not find the schedd.
var ErrLocateSchedd = errors.New("could not locate the schedd")

// ErrHoldDenied is returned by a Holder when the schedd refused the hold
// for lack of authorization.
var ErrHoldDenied = errors.New("the schedd refused the hold")

// Hold failure categories, as HoldFailure reports them.
const (
	HoldFailureLocate      = "locate-failed"
	HoldFailureDenied      = "denied"
	HoldFailureNothingHeld = "nothing-held"
	HoldFailureTimeout     = "timeout"
	HoldFailureError       = "error"
)

// HoldFailure names the category of a failed hold call from the error's type
// or sentinel. The category, not the error's text, is what is published:
// that text can carry what a remote server said.
func HoldFailure(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrNothingHeld):
		return HoldFailureNothingHeld
	case errors.Is(err, ErrHoldDenied):
		return HoldFailureDenied
	case errors.Is(err, ErrLocateSchedd):
		return HoldFailureLocate
	case errors.Is(err, context.DeadlineExceeded):
		return HoldFailureTimeout
	default:
		return HoldFailureError
	}
}

// noteWouldHold counts a would-hold verdict the first time it is seen for a
// job, and logs it then unless the job is about to be held. A verdict is its
// reason class and input; the hold reason's text also carries the latest
// observation time, which changes every round.
func (c *Checker) noteWouldHold(v JobVerdict, owner string, enforced bool, cfg Config) {
	iv := firstHoldable(v.Inputs)
	key := string(iv.State) + "\x00" + iv.URL
	c.mu.Lock()
	if c.seen[v.Job] == nil {
		c.seen[v.Job] = map[string]bool{}
	}
	first := !c.seen[v.Job][key]
	c.seen[v.Job][key] = true
	if first {
		if iv.State == StateNotFound {
			c.stats.WouldHoldNotFoundTotal++
		} else {
			c.stats.WouldHoldDeniedTotal++
		}
		if !enforced && cfg.Mode == ModeEnforcing {
			c.stats.NotEnforcedTotal++
		}
	}
	c.mu.Unlock()
	if !first || enforced {
		return
	}
	if cfg.Mode == ModeEnforcing {
		c.infof("sandbox validation: not holding job %s (owner %s, %s; owner not in the enforced users): %s", v.Job, owner, iv.State, v.HoldReason)
		return
	}
	c.infof("sandbox validation (observing): would hold job %s (owner %s, %s): %s", v.Job, owner, iv.State, v.HoldReason)
}

// HoldConstraint selects exactly the targets, only while they are idle, still
// have the owner and the inputs that were checked.
func HoldConstraint(targets []HoldTarget) string {
	parts := make([]string, len(targets))
	for i, t := range targets {
		parts[i] = fmt.Sprintf("(ClusterId == %d && ProcId == %d && %s && %s && %s)",
			t.ID.Cluster, t.ID.Proc, pinString("Owner", t.Owner), pinString("TransferInput", t.TransferInput), pinString("ContainerImage", t.ContainerImage))
	}
	return "JobStatus == 1 && (" + strings.Join(parts, " || ") + ")"
}

// pinString is a ClassAd test that attr still has value; an empty value
// matches an absent or empty attribute.
func pinString(attr, value string) string {
	if value == "" {
		return fmt.Sprintf("(%s =?= undefined || %s =?= \"\")", attr, attr)
	}
	return fmt.Sprintf("%s =?= %s", attr, QuoteClassAdString(value))
}

// QuoteClassAdString renders s as a ClassAd string literal.
func QuoteClassAdString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch == '\\':
			b.WriteString(`\\`)
		case ch == '"':
			b.WriteString(`\"`)
		case ch < 0x20 || ch == 0x7f:
			fmt.Fprintf(&b, `\%03o`, ch)
		default:
			b.WriteByte(ch)
		}
	}
	b.WriteByte('"')
	return b.String()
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

// originHost is an origin URL's host, for the debug log.
func originHost(o string) string {
	if u, err := url.Parse(o); err == nil {
		return u.Host
	}
	return "?"
}

func describeDirector(r directorResult) string {
	switch r.outcome {
	case outcomeRedirect:
		hosts := make([]string, len(r.origins))
		for i, o := range r.origins {
			hosts[i] = originHost(o)
		}
		return fmt.Sprintf("redirect, namespace %s require-token=%v issuers=%v origins=%v complete=%v",
			r.namespace.Namespace, r.namespace.RequireToken, r.namespace.Issuers, hosts, r.complete)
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
	return "; " + msg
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
