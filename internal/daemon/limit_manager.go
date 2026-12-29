package daemon

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/parser"
	"github.com/bbockelm/pelican-ap-manager/internal/control"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	htcondor "github.com/htcondor/golang-htcondor"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

const (
	// defaultLimitInterval is the rate window for schedd limits (aligned with negotiation cycle)
	defaultLimitInterval = 60 * time.Second

	// defaultLimitLease is how long a limit the daemon installs stays alive
	// without being renewed, when nothing configures it: the schedd's default
	// STARTUP_LIMIT_MAX_EXPIRATION. The configured lease is that knob's value
	// (see config.LimitLease).
	//
	// The lease is as long as the schedd allows because every renewal is a
	// CREATE_STARTUP_LIMIT, and a schedd that refills the limit's token bucket
	// on update admits up to a further rate's worth of jobs per renewal. The
	// cost is that a crashed daemon leaves its limits in force for up to one
	// lease.
	defaultLimitLease = 5 * time.Minute

	// minRenewalTick bounds how often the renewal timer checks for due leases.
	minRenewalTick = 200 * time.Millisecond

	// limitExpirationInactivity is how long a dynamic rule outlives its pair
	// leaving RED while its limit holds back no job (Service.retireDynamicRules).
	limitExpirationInactivity = 600 * time.Second

	// ewmaAlpha is the smoothing factor for EWMA calculation (window ~= 2/(alpha+1) intervals)
	ewmaAlpha = 0.2
)

// UserSitePair identifies a (user,site) combination for rate limiting
type UserSitePair struct {
	User string
	Site string
}

// limitManager owns the schedd startup limits this daemon installs.
//
// It is driven by rules (internal/ratelimit), not by control state directly:
// the caller decides which rules should exist -- the operator's static policy
// plus, when enforcing, the control loop's dynamic conclusions -- and this
// reconciles the schedd against that set. Keeping the decision and the
// installation apart is what lets observing mode withhold the dynamic rules
// without the schedd-facing code knowing anything about modes.
// scheddLimits is the slice of the schedd this manager uses. It exists so the
// reconcile/renew/expire logic can be tested without a running HTCondor -- the
// absence of which is how a lease that was never renewed, and an expiration
// sent in the wrong units, both went unnoticed.
type scheddLimits interface {
	CreateStartupLimit(ctx context.Context, req *htcondor.StartupLimitRequest) (string, error)
	QueryStartupLimits(ctx context.Context, uuid, tag string) ([]*htcondor.StartupLimit, error)
	// Name is here for the log lines: a failure to talk to the schedd is only
	// actionable if it says which schedd.
	Name() string
}

type limitManager struct {
	schedd scheddLimits
	logger *htcondorlogging.Logger

	// mu guards activeLimits and cfg. Lease renewal runs on its own timer,
	// independent of the advertise cycle that reconciles policy, so the two can
	// reach this map at once.
	mu           sync.Mutex
	activeLimits map[string]*limitState // keyed by the schedd limit name (rule.LimitName())
	cfg          limitConfig

	daemonName    string
	siteAttribute string

	// failures holds, by limit name, rules whose limit could not be installed.
	// A rule leaves it once its limit is installed or the rule is dropped.
	failures map[string]limitFailure

	// disabledReason is why the schedd's limits cannot be read, while
	// cfg.enabled is false.
	disabledReason string

	// shortGrant is the warning for a schedd granting shorter leases than
	// requested, and grantedLease the shortest such grant; empty and zero
	// otherwise.
	shortGrant   string
	grantedLease time.Duration
}

type limitConfig struct {
	interval             time.Duration
	expirationInactivity time.Duration
	lease                time.Duration
	ewmaAlpha            float64
	enabled              bool
}

type limitState struct {
	uuid        string
	rule        ratelimit.Rule
	lastHit     time.Time
	lastUpdated time.Time
	rateCount   int
	rateWindow  time.Duration
	hitCount    int64
	jobsSkipped int64

	// jobsAllowed and matchesIgnored are the schedd's own counters for this
	// limit. jobsAllowed is the one that says whether the limit's expression
	// ever matched a job at all -- without it, a limit that matches nothing and
	// a limit that matches everything but never has to throttle are both
	// completely silent, which is indistinguishable from the daemon not having
	// installed anything.
	jobsAllowed    int64
	matchesIgnored int64

	// expression is the limit's match expression as the schedd reports it
	// (JOB and MACHINE rewritten to MY and TARGET); until the first query, the
	// expression this daemon sent.
	expression string

	// pending is the latest rule reconcile asked for while the installed limit
	// was close enough to it not to be rewritten; the next renewal installs it.
	pending *ratelimit.Rule

	// pushErr is why the last create-or-renew of this limit failed, empty once
	// one succeeds.
	pushErr string

	// grantedExpiry is when the schedd says the limit expires, learned by
	// querying it after each write and on every reconcile; zero until known.
	// The schedd may grant less than requestedLease (its own
	// STARTUP_LIMIT_MAX_EXPIRATION), so renewal is scheduled from this too.
	grantedExpiry time.Time

	// requestedLease is the lease asked for in the last write; zero for an
	// adopted limit not yet rewritten.
	requestedLease time.Duration

	// leaseWarning is set when the schedd granted less than requestedLease.
	leaseWarning string

	// wanted is set once reconcile has matched the limit to a wanted rule.
	// Only wanted limits are renewed; an adopted limit is not wanted until
	// the first reconcile after a restart says so.
	wanted bool
}

// limitFailure records a rule whose limit the schedd has not accepted.
type limitFailure struct {
	rule   ratelimit.Rule
	reason string
}

// newLimitManager creates a limit manager for the schedd
func newLimitManager(schedd scheddLimits, daemonName string, siteAttribute string, logger *htcondorlogging.Logger) *limitManager {
	m := &limitManager{
		schedd:        schedd,
		logger:        logger,
		activeLimits:  make(map[string]*limitState),
		daemonName:    daemonName,
		siteAttribute: siteAttribute,
		cfg: limitConfig{
			interval:             defaultLimitInterval,
			expirationInactivity: limitExpirationInactivity,
			lease:                defaultLimitLease,
			ewmaAlpha:            ewmaAlpha,
			enabled:              true,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.adopt(ctx); err != nil {
		m.disable(err)
	}
	return m
}

// disable records that the schedd's limits cannot be read. Logged at error
// level when the reason changes; reconcile retries every cycle.
func (m *limitManager) disable(err error) {
	// Not necessarily a schedd too old for startup limits: an unreachable
	// schedd, or one this daemon cannot authenticate to, lands here too. Say
	// which schedd, and do not assert the cause.
	reason := fmt.Sprintf("cannot read startup limits from schedd %s: %s", m.schedd.Name(), shortReason(err))
	if reason != m.disabledReason {
		m.logger.Errorf(htcondorlogging.DestinationGeneral,
			"%s; no limits are installed (schedd too old, unreachable, or not authorized)", reason)
	}
	m.cfg.enabled = false
	m.disabledReason = reason
}

// adopt queries the schedd for the limits carrying this daemon's tag and
// tracks them. An error means the schedd's limits cannot be read at all.
func (m *limitManager) adopt(ctx context.Context) error {
	limits, err := m.schedd.QueryStartupLimits(ctx, "", m.daemonName)
	if err != nil {
		return err
	}

	// Re-adopt limits this daemon (or a previous incarnation of it) installed.
	// The limit's Name is derived from the rule name, so it is the key that
	// survives a restart; the expression is parsed only to describe what was
	// adopted, since reconcile rewrites it from the rule anyway.
	for _, limitInfo := range limits {
		if limitInfo.Name == "" {
			m.logger.Infof(htcondorlogging.DestinationGeneral, "skipping unnamed limit %s during re-adoption", limitInfo.UUID)
			continue
		}
		if _, known := m.activeLimits[limitInfo.Name]; known {
			continue
		}
		// The schedd reaps expired limits only periodically and lists them
		// until then, including ones released by a previous shutdown.
		if limitInfo.ExpiresAt > 0 && limitInfo.ExpiresAt <= time.Now().Unix() {
			continue
		}
		origin, ok := limitOrigin(limitInfo.Name)
		if !ok {
			m.logger.Infof(htcondorlogging.DestinationGeneral,
				"limit %s (%s) carries this daemon's tag but no rule name; releasing it", limitInfo.UUID, limitInfo.Name)
			if err := m.shortenLease(ctx, limitInfo.Name, &limitState{
				uuid: limitInfo.UUID, rateCount: limitInfo.RateCount,
				rateWindow: time.Duration(limitInfo.RateWindow) * time.Second,
				rule:       ratelimit.Rule{Expression: limitInfo.Expression},
			}); err != nil {
				m.logger.Errorf(htcondorlogging.DestinationGeneral, "could not release limit %s: %v", limitInfo.UUID, err)
			}
			continue
		}

		lastHit := time.Now()
		if limitInfo.LastIgnored > 0 {
			lastHit = time.Unix(limitInfo.LastIgnored, 0)
		}

		window := time.Duration(limitInfo.RateWindow) * time.Second
		if window <= 0 {
			window = m.cfg.interval
		}

		state := &limitState{
			uuid:        limitInfo.UUID,
			rule:        ratelimit.Rule{Name: limitInfo.Name, Origin: origin, Expression: limitInfo.Expression, RateCount: limitInfo.RateCount, RateWindow: window},
			lastHit:     lastHit,
			lastUpdated: time.Now(),
			rateCount:   limitInfo.RateCount,
			rateWindow:  window,
			expression:  limitInfo.Expression,
			// Start from the schedd's count so that skips from before this
			// daemon started are not taken for new ones on the first refresh.
			jobsSkipped: limitInfo.JobsSkipped,
		}
		if limitInfo.ExpiresAt > 0 {
			state.grantedExpiry = time.Unix(limitInfo.ExpiresAt, 0)
		}
		m.activeLimits[limitInfo.Name] = state

		if user, site, ok := parseLimitExpression(limitInfo.Expression, m.siteAttribute); ok {
			m.logger.Infof(htcondorlogging.DestinationGeneral, "re-adopted limit %s (%s) for user=%s site=%s: %d jobs/%ds",
				limitInfo.UUID, limitInfo.Name, user, site, limitInfo.RateCount, limitInfo.RateWindow)
		} else {
			m.logger.Infof(htcondorlogging.DestinationGeneral, "re-adopted limit %s (%s): %d jobs/%ds (expression %q)",
				limitInfo.UUID, limitInfo.Name, limitInfo.RateCount, limitInfo.RateWindow, limitInfo.Expression)
		}
	}

	if len(m.activeLimits) > 0 {
		m.logger.Infof(htcondorlogging.DestinationGeneral, "re-adopted %d existing limits from schedd", len(m.activeLimits))
	}
	return nil
}

// limitOrigin derives a limit's origin from its name (Rule.LimitName).
func limitOrigin(name string) (ratelimit.Origin, bool) {
	for _, o := range []ratelimit.Origin{ratelimit.OriginStatic, ratelimit.OriginDynamic} {
		if strings.HasPrefix(name, "pelican_"+string(o)+"_") {
			return o, true
		}
	}
	return "", false
}

// reconcile makes the schedd's startup limits match the given rule set: it
// creates limits that are missing, updates those whose rate has moved
// materially, and drops those whose rule is gone and which have not been hit
// recently.
//
// The rules passed in are already filtered for the enforcement mode -- an
// observing daemon simply hands over fewer of them.
func (m *limitManager) reconcile(ctx context.Context, rules []ratelimit.Rule) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.cfg.enabled {
		if err := m.adopt(ctx); err != nil {
			m.disable(err)
			// Every rule is refused for the same reason.
			m.failures = make(map[string]limitFailure, len(rules))
			for _, rule := range rules {
				m.failures[rule.LimitName()] = limitFailure{rule: rule, reason: m.disabledReason}
			}
			return nil
		}
		m.logger.Infof(htcondorlogging.DestinationGeneral, "startup limits readable on schedd %s again", m.schedd.Name())
		m.cfg.enabled = true
		m.disabledReason = ""
	}

	// Notice limits the schedd no longer holds before deciding what to push,
	// so a lapsed limit is reinstalled in the same cycle.
	if err := m.refreshLimitStats(ctx); err != nil {
		m.logger.Infof(htcondorlogging.DestinationGeneral, "limit refresh error: %v", err)
	}

	desired := make(map[string]ratelimit.Rule, len(rules))
	for _, rule := range rules {
		key := rule.LimitName()
		desired[key] = rule

		existing, exists := m.activeLimits[key]
		if exists {
			existing.wanted = true
		}
		if !exists {
			if err := m.createLimit(ctx, rule); err != nil {
				m.recordFailure(rule, err)
			} else {
				delete(m.failures, key)
			}
			continue
		}

		// A limit is rewritten only when the rule moved (see shouldUpdateLimit)
		// or its lease is due. Every write is a CREATE_STARTUP_LIMIT, and a
		// schedd that refills the token bucket on update admits up to a further
		// rate's worth of jobs each time.
		changed := m.shouldUpdateLimit(existing, rule)
		if !changed && !m.leaseDue(existing, time.Now()) {
			pending := rule
			existing.pending = &pending
			continue
		}
		if err := m.renewLimit(ctx, existing, rule, changed); err != nil {
			m.recordPushError(existing, err)
		}
	}

	for key := range m.failures {
		if _, wanted := desired[key]; !wanted {
			delete(m.failures, key)
		}
	}

	// A limit whose rule is not wanted is released now, whatever its recent
	// hits. Deciding how long a dynamic rule outlives its pair leaving RED is
	// the caller's (see Service.updateScheddLimits).
	for key, limit := range m.activeLimits {
		if _, wanted := desired[key]; !wanted {
			m.releaseLimit(ctx, key, limit, "its rule is not wanted")
		}
	}

	return nil
}

// shortReason is an error's message on one line, capped for an ad attribute.
func shortReason(err error) string {
	msg := strings.Join(strings.Fields(err.Error()), " ")
	if len(msg) > 240 {
		msg = msg[:239] + "…"
	}
	return msg
}

// recordFailure notes that a rule's limit could not be installed, logging at
// error level when the reason differs from the last one recorded for it.
func (m *limitManager) recordFailure(rule ratelimit.Rule, err error) {
	if m.failures == nil {
		m.failures = make(map[string]limitFailure)
	}
	key := rule.LimitName()
	reason := shortReason(err)
	if prev, ok := m.failures[key]; !ok || prev.reason != reason {
		m.logger.Errorf(htcondorlogging.DestinationGeneral,
			"schedd %s refused the %s limit for rule %s: %s", m.schedd.Name(), rule.Origin, rule.Name, reason)
	}
	m.failures[key] = limitFailure{rule: rule, reason: reason}
}

// recordPushError notes a failed rewrite of an installed limit, logging at
// error level when the reason changes.
func (m *limitManager) recordPushError(limit *limitState, err error) {
	reason := shortReason(err)
	if reason != limit.pushErr {
		m.logger.Errorf(htcondorlogging.DestinationGeneral,
			"schedd %s refused the update of limit %s (rule %s): %s", m.schedd.Name(), limit.uuid, limit.rule.Name, reason)
	}
	limit.pushErr = reason
}

// setLease changes the lease for subsequent writes; a reconfigure can change
// it.
func (m *limitManager) setLease(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cfg.lease = d
}

// renewAfter is how old a limit's last write may get before it is renewed:
// two thirds of the lease, leaving a third of it for retries.
func (m *limitManager) renewAfter() time.Duration {
	lease := m.cfg.lease
	if lease <= 0 {
		lease = defaultLimitLease
	}
	return lease * 2 / 3
}

// leaseDue reports whether a limit's lease needs renewing: two thirds of the
// way from its last write to the earlier of the expiry this daemon requested
// and the one the schedd granted. This daemon's reading of
// STARTUP_LIMIT_MAX_EXPIRATION can differ from the schedd's.
func (m *limitManager) leaseDue(limit *limitState, now time.Time) bool {
	after := m.renewAfter()
	if !limit.grantedExpiry.IsZero() {
		if g := limit.grantedExpiry.Sub(limit.lastUpdated) * 2 / 3; g < after {
			after = g
		}
	}
	return !now.Before(limit.lastUpdated.Add(after))
}

// learnGrant asks the schedd what expiry it granted a limit just written.
// On failure the next reconcile's query supplies it.
func (m *limitManager) learnGrant(ctx context.Context, limit *limitState) {
	limits, err := m.schedd.QueryStartupLimits(ctx, limit.uuid, "")
	if err != nil || len(limits) == 0 || limits[0].ExpiresAt <= 0 {
		return
	}
	m.noteGrant(limit, time.Unix(limits[0].ExpiresAt, 0))
}

// grantedLength is the lease the schedd granted at writtenAt. The schedd
// computes ExpiresAt from whole seconds, so the write time is truncated too.
func grantedLength(writtenAt, expiry time.Time) time.Duration {
	return expiry.Sub(writtenAt.Truncate(time.Second))
}

// grantSlack absorbs the schedd's whole-second ExpiresAt and the round trip.
const grantSlack = 2 * time.Second

// noteGrant records the expiry the schedd reports for a limit, and warns
// (once, until grants are whole again) when it is shorter than requested.
func (m *limitManager) noteGrant(limit *limitState, expiry time.Time) {
	limit.grantedExpiry = expiry
	if limit.requestedLease <= 0 {
		return
	}
	granted := grantedLength(limit.lastUpdated, expiry)
	if granted >= limit.requestedLease-grantSlack {
		limit.leaseWarning = ""
		if m.shortGrant != "" && granted >= m.cfg.lease-grantSlack {
			m.shortGrant = ""
			m.grantedLease = 0
		}
		return
	}
	limit.leaseWarning = fmt.Sprintf("schedd granted %s leases, requested %s; set STARTUP_LIMIT_MAX_EXPIRATION for the schedd",
		granted, limit.requestedLease)
	if m.shortGrant == "" {
		m.logger.Warnf(htcondorlogging.DestinationGeneral, "schedd %s granted %s leases, requested %s; set STARTUP_LIMIT_MAX_EXPIRATION for the schedd. Renewing at two thirds of the granted lease.",
			m.schedd.Name(), granted, limit.requestedLease)
	}
	m.shortGrant = limit.leaseWarning
	if m.grantedLease == 0 || granted < m.grantedLease {
		m.grantedLease = granted
	}
}

// dynamicRuleName is the stable rule name for the control loop's own limit on a
// (user, site) pair. It has to be deterministic: it is how a limit installed by
// a previous incarnation of the daemon is recognized as this pair's limit
// rather than orphaned and re-created.
func dynamicRuleName(pair UserSitePair) string {
	name := ratelimit.Label(pair.User, 20) + "_at_" + ratelimit.Label(pair.Site, 20)
	// "_at_" inside a field would make two pairs read the same.
	if strings.Contains(pair.User, "_at_") || strings.Contains(pair.Site, "_at_") {
		name += "_" + ratelimit.ShortHash(pair.User+"\x00"+pair.Site)
	}
	return name
}

// dynamicRule builds the control loop's rule for a (user, site) pair from the
// capacity the AIMD controller settled on.
func (m *limitManager) dynamicRule(pair UserSitePair, state control.PairState, cfg control.Config, sources []string) ratelimit.Rule {
	return ratelimit.Rule{
		Name:       dynamicRuleName(pair),
		Origin:     ratelimit.OriginDynamic,
		User:       pair.User,
		Site:       pair.Site,
		Sources:    sources,
		RateCount:  m.calculateRateCountFromCapacity(state.CapacityGBPerMin, cfg),
		RateWindow: m.cfg.interval,
		Note: fmt.Sprintf("control loop: %.1f GB/min capacity for %s at %s",
			state.CapacityGBPerMin, pair.User, pair.Site),
		UpdatedAt: time.Now(),
	}
}

// calculateRateCountFromCapacity converts capacity (GB/min) to jobs per interval
func (m *limitManager) calculateRateCountFromCapacity(capacityGBPerMin float64, cfg control.Config) int {
	if capacityGBPerMin <= 0 {
		capacityGBPerMin = cfg.MinCapacityGBPerMin
	}

	// Scale capacity to the limit interval
	intervalMin := m.cfg.interval.Minutes()
	capacityGBPerInterval := capacityGBPerMin * intervalMin

	// Use default job cost for now
	// TODO: Improve with actual sandbox size estimates
	jobCostGB := cfg.DefaultJobCostGB
	if jobCostGB <= 0 {
		jobCostGB = 10.0 // Default 10GB per job
	}

	// Calculate jobs per interval
	jobsPerInterval := capacityGBPerInterval / jobCostGB

	// Apply floor
	minJobsPerInterval := cfg.MinJobStartPerMinute * intervalMin
	if jobsPerInterval < minJobsPerInterval {
		jobsPerInterval = minJobsPerInterval
	}

	return int(math.Ceil(jobsPerInterval))
}

// shouldUpdateLimit reports whether an installed limit has drifted from its
// rule enough to be worth a schedd round trip.
//
// A static rule is compared exactly: the operator wrote a number and expects
// that number, so any change is worth pushing. A dynamic rule is compared with
// a 20% deadband, because the AIMD controller moves its capacity on every cycle
// and rewriting the limit each time would be pure churn.
func (m *limitManager) shouldUpdateLimit(existing *limitState, rule ratelimit.Rule) bool {
	if existing.rateWindow != rule.Window() {
		return true
	}
	// The expression can move independently of the rate (a rule's source list
	// grows as new origins are observed), so it has to be compared too.
	if !ratelimit.SameExpression(existing.rule.ClassAdExpression(m.siteAttribute), rule.ClassAdExpression(m.siteAttribute)) {
		return true
	}
	if rule.Origin == ratelimit.OriginStatic {
		return existing.rateCount != rule.RateCount
	}
	if existing.rateCount == 0 {
		return rule.RateCount != 0
	}
	rateDiff := math.Abs(float64(rule.RateCount-existing.rateCount)) / float64(existing.rateCount)
	return rateDiff > 0.2
}

// createLimit installs a new schedd startup limit for a rule.
func (m *limitManager) createLimit(ctx context.Context, rule ratelimit.Rule) error {
	lease := m.leaseFor(rule, time.Now())
	uuid, err := m.pushLimitWithLease(ctx, "", rule, lease)
	if err != nil {
		return fmt.Errorf("create startup limit: %w", err)
	}

	limit := &limitState{
		uuid:           uuid,
		rule:           rule,
		lastHit:        time.Now(),
		lastUpdated:    time.Now(),
		rateCount:      rule.RateCount,
		rateWindow:     rule.Window(),
		expression:     rule.ClassAdExpression(m.siteAttribute),
		requestedLease: lease,
		wanted:         true,
	}
	m.activeLimits[rule.LimitName()] = limit
	m.learnGrant(ctx, limit)

	m.logger.Infof(htcondorlogging.DestinationGeneral, "created %s limit %s (%s): %d jobs/%s, expression %s",
		rule.Origin, uuid, rule.Name, rule.RateCount, rule.Window(), rule.ClassAdExpression(m.siteAttribute))
	return nil
}

// renewLimit extends an installed limit's lease, rewriting its rate at the same
// time. changed says whether the rule moved enough to be worth a log line; a
// plain lease renewal is not logged.
func (m *limitManager) renewLimit(ctx context.Context, existing *limitState, rule ratelimit.Rule, changed bool) error {
	lease := m.leaseFor(rule, time.Now())
	uuid, err := m.pushLimitWithLease(ctx, existing.uuid, rule, lease)
	if err != nil {
		return fmt.Errorf("renew startup limit: %w", err)
	}

	if existing.rule.ClassAdExpression(m.siteAttribute) != rule.ClassAdExpression(m.siteAttribute) {
		existing.expression = rule.ClassAdExpression(m.siteAttribute)
	}
	existing.uuid = uuid
	existing.rule = rule
	existing.pending = nil
	existing.pushErr = ""
	existing.grantedExpiry = time.Time{}
	existing.requestedLease = lease
	existing.rateCount = rule.RateCount
	existing.rateWindow = rule.Window()
	existing.lastUpdated = time.Now()
	m.learnGrant(ctx, existing)

	if changed {
		m.logger.Infof(htcondorlogging.DestinationGeneral, "updated %s limit %s (%s): %d jobs/%s",
			rule.Origin, uuid, rule.Name, rule.RateCount, rule.Window())
	}
	return nil
}

// renewalInterval is how often renewAll checks for due leases: a twelfth of
// the lease, so a due limit is renewed between two thirds and three quarters
// of the way through it, and a failed renewal is retried several times before
// the lease runs out. The check is in memory; only due limits reach the
// schedd.
func (m *limitManager) renewalInterval() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	lease := m.cfg.lease
	if m.grantedLease > 0 && (lease <= 0 || m.grantedLease < lease) {
		lease = m.grantedLease
	}
	return renewalTick(lease)
}

func renewalTick(lease time.Duration) time.Duration {
	if lease <= 0 {
		lease = defaultLimitLease
	}
	if iv := lease / 12; iv >= minRenewalTick {
		return iv
	}
	return minRenewalTick
}

// renewAll renews the limits whose lease is due, without reconsidering policy.
//
// Renewal is a liveness signal, not a decision: it says "this daemon is still
// here". It installs the latest rule reconcile asked for, which differs from
// the installed one only by a rate change inside the dynamic deadband.
func (m *limitManager) renewAll(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.cfg.enabled {
		return
	}
	now := time.Now()
	for _, limit := range m.activeLimits {
		if !limit.wanted || !m.leaseDue(limit, now) {
			continue
		}
		rule := limit.rule
		if limit.pending != nil {
			rule = *limit.pending
		}
		if err := m.renewLimit(ctx, limit, rule, m.shouldUpdateLimit(limit, rule)); err != nil {
			m.recordPushError(limit, err)
		}
	}
}

// pushLimit sends one create-or-update to the schedd. uuid empty means create.
func (m *limitManager) pushLimit(ctx context.Context, uuid string, rule ratelimit.Rule) (string, error) {
	return m.pushLimitWithLease(ctx, uuid, rule, m.leaseFor(rule, time.Now()))
}

func (m *limitManager) pushLimitWithLease(ctx context.Context, uuid string, rule ratelimit.Rule, lease time.Duration) (string, error) {
	req := &htcondor.StartupLimitRequest{
		UUID:       uuid,
		Tag:        m.limitTag(),
		Name:       rule.LimitName(),
		Expression: rule.ClassAdExpression(m.siteAttribute),
		RateCount:  rule.RateCount,
		RateWindow: int(rule.Window().Seconds()),
		Expiration: int(lease.Seconds()),
	}
	return m.schedd.CreateStartupLimit(ctx, req)
}

// leaseFor is how long the schedd should keep this limit without hearing from
// us again.
//
// StartupLimitRequest.Expiration is *seconds from now*, not an absolute time.
// Sending a Unix timestamp here -- as this once did -- asks for a lease roughly
// 56 years long, which the schedd silently clamps to
// STARTUP_LIMIT_MAX_EXPIRATION. The bug was invisible because the clamp made
// every limit come out at the schedd's maximum instead of the intended value.
//
// A rule with its own deadline never gets a lease that outlives it, so a lapsed
// rule cannot keep throttling jobs just because the daemon died at the wrong
// moment.
func (m *limitManager) leaseFor(rule ratelimit.Rule, now time.Time) time.Duration {
	lease := m.cfg.lease
	if lease <= 0 {
		lease = defaultLimitLease
	}
	if !rule.ExpiresAt.IsZero() {
		if until := rule.ExpiresAt.Sub(now); until < lease {
			lease = until
		}
	}
	// The schedd rejects an expiration that is not in the future; one second is
	// the shortest lease it will accept.
	if lease < time.Second {
		lease = time.Second
	}
	return lease
}

// releaseLimit rewrites a limit with a one-second lease and stops tracking
// it. Leases are long, so a limit is not left to run out; if the rewrite
// fails it still lapses at the end of its lease.
func (m *limitManager) releaseLimit(ctx context.Context, key string, limit *limitState, why string) {
	m.logger.Infof(htcondorlogging.DestinationGeneral, "releasing limit %s (%s): %s", limit.uuid, key, why)
	if err := m.shortenLease(ctx, key, limit); err != nil {
		m.logger.Errorf(htcondorlogging.DestinationGeneral,
			"could not release limit %s (%s); it stays in force for up to %s: %v", limit.uuid, key, m.cfg.lease, err)
	}
	delete(m.activeLimits, key)
}

// shortenLease rewrites a limit, as installed, with a one-second lease.
func (m *limitManager) shortenLease(ctx context.Context, key string, limit *limitState) error {
	_, err := m.schedd.CreateStartupLimit(ctx, &htcondor.StartupLimitRequest{
		UUID:       limit.uuid,
		Tag:        m.limitTag(),
		Name:       key,
		Expression: limit.rule.ClassAdExpression(m.siteAttribute),
		RateCount:  limit.rateCount,
		RateWindow: int(limit.rateWindow.Seconds()),
		Expiration: 1,
	})
	return err
}

// releaseAll rewrites every installed limit with a one-second lease, for a
// graceful shutdown: with a lease of hours, a stopped daemon's limits would
// otherwise stay in force that long. A limit that cannot be rewritten lapses
// at the end of its lease.
func (m *limitManager) releaseAll(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.cfg.enabled {
		return
	}
	released := 0
	for key, limit := range m.activeLimits {
		if err := m.shortenLease(ctx, key, limit); err != nil {
			m.logger.Errorf(htcondorlogging.DestinationGeneral,
				"could not release limit %s (%s); it stays in force for up to %s: %v", limit.uuid, key, m.cfg.lease, err)
			continue
		}
		released++
	}
	if released > 0 {
		m.logger.Infof(htcondorlogging.DestinationGeneral, "released %d limits on schedd %s", released, m.schedd.Name())
	}
}

// refreshLimitStats queries the schedd to update lastHit times and statistics
// based on actual usage, and notices limits that are no longer there.
func (m *limitManager) refreshLimitStats(ctx context.Context) error {
	for key, limit := range m.activeLimits {
		limits, err := m.schedd.QueryStartupLimits(ctx, limit.uuid, "")
		if err != nil {
			m.logger.Infof(htcondorlogging.DestinationGeneral, "query limit %s error (skipping): %v", limit.uuid, err)
			continue
		}

		if len(limits) == 0 {
			// The limit is gone from the schedd although we still want it --
			// its lease ran out while we were not looking, or a schedd restart
			// dropped it. Forget it so reconcile installs it again; without
			// this the daemon believes it is still enforcing something that no
			// longer exists.
			m.logger.Infof(htcondorlogging.DestinationGeneral,
				"limit %s (%s) is no longer in the schedd; reinstalling it", limit.uuid, key)
			delete(m.activeLimits, key)
			continue
		}

		if len(limits) > 0 {
			limitInfo := limits[0]
			// Update lastHit if the limit was actually hit (jobs were skipped)
			// The first job a limit admits is the proof that its expression
			// matches something. An operator checking whether a new rule works
			// otherwise has to wait for it to actually throttle, which on a rule
			// that is merely mis-targeted never happens.
			if limitInfo.JobsAllowed > 0 && limit.jobsAllowed == 0 {
				m.logger.Infof(htcondorlogging.DestinationGeneral,
					"limit %s (%s) matched its first job (allowed=%d, expression %q)",
					limit.uuid, key, limitInfo.JobsAllowed, limitInfo.Expression)
			}
			limit.jobsAllowed = limitInfo.JobsAllowed
			limit.matchesIgnored = limitInfo.MatchesIgnored
			skippedSince := limitInfo.JobsSkipped > limit.jobsSkipped
			limit.jobsSkipped = limitInfo.JobsSkipped
			if limitInfo.Expression != "" {
				limit.expression = limitInfo.Expression
			}
			if limitInfo.ExpiresAt > 0 {
				m.noteGrant(limit, time.Unix(limitInfo.ExpiresAt, 0))
			}

			// A limit holds a job back in two ways the schedd counts
			// separately. JobsSkipped grows each time the limit blocks a job;
			// LastIgnored is set only when a negotiator match is discarded
			// because of it. Once its jobs are blocked the schedd mostly stops
			// asking for matches for them, so LastIgnored stops moving while
			// JobsSkipped keeps growing. The schedd records no time for a skip,
			// so a skip count that grew since the last refresh is a hit now.
			newLastHit := time.Time{}
			if limitInfo.LastIgnored > 0 {
				newLastHit = time.Unix(limitInfo.LastIgnored, 0)
			}
			if skippedSince {
				newLastHit = time.Now()
			}
			if newLastHit.After(limit.lastHit) {
				limit.lastHit = newLastHit
				limit.hitCount++
				m.logger.Infof(htcondorlogging.DestinationGeneral,
					"limit %s (%s) was hit at %v (allowed=%d skipped=%d ignored=%d users=%q)",
					limit.uuid, key, limit.lastHit, limit.jobsAllowed, limit.jobsSkipped,
					limit.matchesIgnored, limitInfo.IgnoredUsers)
			}
			m.activeLimits[key] = limit
		}
	}

	return nil
}

// InstalledStats summarizes what the schedd is actually holding for this daemon.
//
// It reports the limits as the schedd sees them, not as the daemon intends them:
// "installable=2" says what was asked for, and a limit can be absent, expired or
// matching nothing while that number stays reassuringly constant.
type InstalledStats struct {
	Installed int   // limits the schedd confirmed it holds
	Allowed   int64 // jobs these limits let through -- zero means nothing matched
	Skipped   int64 // jobs held back, i.e. the limits doing their job
	Ignored   int64 // matches discarded because a limit was out of tokens
}

// installedStats reads the counters gathered by the last refresh.
func (m *limitManager) installedStats() InstalledStats {
	m.mu.Lock()
	defer m.mu.Unlock()

	st := InstalledStats{Installed: len(m.activeLimits)}
	for _, limit := range m.activeLimits {
		st.Allowed += limit.jobsAllowed
		st.Skipped += limit.jobsSkipped
		st.Ignored += limit.matchesIgnored
	}
	return st
}

// limitTag returns the static tag used for all limits managed by this daemon
func (m *limitManager) limitTag() string {
	return m.daemonName
}

// parseLimitExpression extracts user and site from a limit expression using ClassAd AST parsing
// Handles both old format: (User == "user" && TARGET.<SiteAttribute> == "site")
// And new format: (JOB.Owner =?= "user" && regexp(...) && TARGET.<SiteAttribute> =?= "site")
// siteAttribute is PELICAN_MANAGER_SITE_ATTRIBUTE; the TARGET attribute is the
// machine attribute derived from it.
func parseLimitExpression(expr string, siteAttribute string) (user, site string, ok bool) {
	siteAttribute = ratelimit.MachineSiteAttribute(siteAttribute)
	// Wrap the expression in a ClassAd format so the parser accepts it
	// parser.Parse only works with full ClassAd documents
	wrappedExpr := fmt.Sprintf("[ tmp = %s ]", expr)

	// Parse as a ClassAd
	classAd, err := parser.ParseClassAd(wrappedExpr)
	if err != nil {
		return "", "", false
	}

	// Extract the 'tmp' attribute which contains our expression
	if len(classAd.Attributes) == 0 {
		return "", "", false
	}

	// Find the tmp attribute in the list
	var tmpExpr ast.Expr
	for _, attr := range classAd.Attributes {
		if attr.Name == "tmp" {
			tmpExpr = attr.Value
			break
		}
	}

	if tmpExpr == nil {
		return "", "", false
	}

	// Walk the AST to find user and site values
	user, site = walkExprForUserAndSite(tmpExpr, siteAttribute)
	ok = user != "" && site != ""
	return
}

// walkExprForUserAndSite recursively walks a ClassAd AST node to find user and site values
func walkExprForUserAndSite(node ast.Expr, siteAttribute string) (user, site string) {
	if node == nil {
		return "", ""
	}

	switch n := node.(type) {
	case *ast.ParenExpr:
		// The parser preserves explicit parentheses as their own node, and
		// buildLimitExpression wraps both the whole expression and the source
		// disjunction in them, so descend through.
		return walkExprForUserAndSite(n.Inner, siteAttribute)

	case *ast.BinaryOp:
		// Check if this is a comparison operator (==, =?=, or is)
		// Note: The AST represents =?= as "is"
		if n.Op == "==" || n.Op == "=?=" || n.Op == "is" {
			// Check if right side is a string literal
			if strLit, ok := n.Right.(*ast.StringLiteral); ok {
				// Check left side for different patterns

				// Pattern 1: Simple attribute reference (e.g., User)
				if attrRef, ok := n.Left.(*ast.AttributeReference); ok {
					// Match User (no scope) or Owner (MY scope)
					if (attrRef.Scope == ast.NoScope && attrRef.Name == "User") ||
						(attrRef.Scope == ast.MyScope && attrRef.Name == "Owner") {
						user = strLit.Value
					}
					// Match TARGET.<SiteAttribute>
					if attrRef.Scope == ast.TargetScope && attrRef.Name == siteAttribute {
						site = strLit.Value
					}
				}

				// Pattern 2: Select expression (e.g., JOB.Owner, TARGET.Site)
				if selectExpr, ok := n.Left.(*ast.SelectExpr); ok {
					// Check if Record is an AttributeReference
					if recordAttr, ok := selectExpr.Record.(*ast.AttributeReference); ok {
						// Match JOB.Owner
						if recordAttr.Name == "JOB" && selectExpr.Attr == "Owner" {
							user = strLit.Value
						}
						// Match TARGET.<SiteAttribute>
						if recordAttr.Name == "TARGET" && selectExpr.Attr == siteAttribute {
							site = strLit.Value
						}
					}
				}
			}
		}

		// Recursively search in logical operators (&& or ||)
		if n.Op == "&&" || n.Op == "||" {
			u1, s1 := walkExprForUserAndSite(n.Left, siteAttribute)
			u2, s2 := walkExprForUserAndSite(n.Right, siteAttribute)
			if user == "" && u1 != "" {
				user = u1
			}
			if user == "" && u2 != "" {
				user = u2
			}
			if site == "" && s1 != "" {
				site = s1
			}
			if site == "" && s2 != "" {
				site = s2
			}
		}

	case *ast.FunctionCall:
		// Recursively check function arguments in case there are nested conditions
		for _, arg := range n.Args {
			u, s := walkExprForUserAndSite(arg, siteAttribute)
			if user == "" && u != "" {
				user = u
			}
			if site == "" && s != "" {
				site = s
			}
		}

	case ast.Expr:
		// For other expression types, we don't need to handle them
		// but this makes the type switch exhaustive for the Expr interface
	}

	return user, site
}

// getLimitInfo returns the control loop's own limit for a user+site pair, if
// one is installed. A static rule that happens to cover the same pair is not
// reported here: these accessors feed the per-pair fields of the summary ads,
// which describe what the controller decided, not the whole policy in force.
func (m *limitManager) getLimitInfo(pair UserSitePair) (rateCount int, rateWindow int, active bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.cfg.enabled {
		return 0, 0, false
	}

	if limit, ok := m.dynamicLimit(pair); ok {
		return limit.rateCount, int(limit.rateWindow.Seconds()), true
	}
	return 0, int(m.cfg.interval.Seconds()), false
}

// getLimitStats returns statistics for a user+site pair limit
func (m *limitManager) getLimitStats(pair UserSitePair) (hitCount int64, jobsSkipped int64, jobsAllowed int64, lastHit time.Time, exists bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.cfg.enabled {
		return 0, 0, 0, time.Time{}, false
	}

	if limit, ok := m.dynamicLimit(pair); ok {
		return limit.hitCount, limit.jobsSkipped, limit.jobsAllowed, limit.lastHit, true
	}
	return 0, 0, 0, time.Time{}, false
}

// getLimitUUID returns the UUID of the active limit for a user+site pair
func (m *limitManager) getLimitUUID(pair UserSitePair) (uuid string, exists bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.cfg.enabled {
		return "", false
	}

	if limit, ok := m.dynamicLimit(pair); ok {
		return limit.uuid, true
	}
	return "", false
}

// dynamicLimit finds the installed limit for a pair's control-loop rule.
func (m *limitManager) dynamicLimit(pair UserSitePair) (*limitState, bool) {
	key := ratelimit.Rule{Name: dynamicRuleName(pair), Origin: ratelimit.OriginDynamic}.LimitName()
	limit, ok := m.activeLimits[key]
	return limit, ok
}

// installedLimit is one limit the schedd is holding on this daemon's behalf,
// flattened for reporting.
type installedLimit struct {
	rule        ratelimit.Rule
	uuid        string
	rateCount   int
	rateWindow  time.Duration
	hitCount    int64
	jobsSkipped int64
	lastHit     time.Time
	expression  string

	// active is false for a rule whose limit the schedd has not accepted; err
	// says why. err is also set on an installed limit whose last update was
	// refused.
	active bool
	err    string

	// grantedLease is the lease the schedd granted on the last write, zero
	// when unknown; leaseWarning is set when it is shorter than requested.
	grantedLease time.Duration
	leaseWarning string
}

// installedLimits returns every limit this daemon currently has in the schedd.
//
// getLimitInfo and friends answer only for the control loop's own (user, site)
// limits, because that is all the per-pair ads needed. A static rule -- the
// operator's own policy, and the thing most likely to be asked about -- was
// therefore installed in the schedd and invisible in what the daemon published.
// lastHitOf is when the named limit last held back a job (or was installed),
// if it is tracked.
func (m *limitManager) lastHitOf(name string) (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.activeLimits[name]; ok {
		return l.lastHit, true
	}
	return time.Time{}, false
}

// limitExpiry is when a limit stops applying, as best known: the expiry the
// schedd granted, else the lease requested at the last write; zero if unknown.
func limitExpiry(limit *limitState) time.Time {
	if !limit.grantedExpiry.IsZero() {
		return limit.grantedExpiry
	}
	if limit.requestedLease > 0 {
		return limit.lastUpdated.Add(limit.requestedLease)
	}
	return time.Time{}
}

func grantedLeaseOf(limit *limitState) time.Duration {
	if limit.grantedExpiry.IsZero() || limit.requestedLease <= 0 {
		return 0
	}
	return grantedLength(limit.lastUpdated, limit.grantedExpiry)
}

func (m *limitManager) installedLimits() []installedLimit {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]installedLimit, 0, len(m.activeLimits)+len(m.failures))
	now := time.Now()
	for key, f := range m.failures {
		if _, installed := m.activeLimits[key]; installed {
			continue // reported with the installed limit below
		}
		out = append(out, installedLimit{
			rule:       f.rule,
			rateCount:  f.rule.RateCount,
			rateWindow: f.rule.Window(),
			expression: f.rule.ClassAdExpression(m.siteAttribute),
			err:        f.reason,
		})
	}
	for key, limit := range m.activeLimits {
		errText := limit.pushErr
		if f, ok := m.failures[key]; ok && errText == "" {
			errText = f.reason
		}
		active := true
		if exp := limitExpiry(limit); !exp.IsZero() && !now.Before(exp) {
			// Not renewed in time: the schedd no longer applies it.
			active = false
			if errText == "" {
				errText = "lease expired"
			}
		}
		out = append(out, installedLimit{
			rule:         limit.rule,
			uuid:         limit.uuid,
			rateCount:    limit.rateCount,
			rateWindow:   limit.rateWindow,
			hitCount:     limit.hitCount,
			jobsSkipped:  limit.jobsSkipped,
			lastHit:      limit.lastHit,
			expression:   limit.expression,
			active:       active,
			err:          errText,
			leaseWarning: limit.leaseWarning,
			grantedLease: grantedLeaseOf(limit),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].rule.Name < out[j].rule.Name })
	return out
}
