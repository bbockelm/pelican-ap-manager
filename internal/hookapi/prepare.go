package hookapi

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"sync"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// maxLocalCaches bounds the EP-advertised caches used.
const maxLocalCaches = 8

// reqState accumulates one request's results. Work that outlives the
// answer may still write to it; the answer is a snapshot under mu.
type reqState struct {
	mu       sync.Mutex
	sums     [][]shadowhook.Checksum
	sumAt    []time.Time
	sumDone  []chan struct{}
	caches   []string
	chosen   int
	pins     map[string][]string // host:port -> pins
	planned  int
	started  int
	finished int
	observed []map[string][]shadowhook.Checksum // per input: cache -> what it reported
}

// Prepare does the work for one job start and answers within the time
// budget with whatever is known by then.
func (p *Preparer) Prepare(ctx context.Context, job Job, ep shadowhook.EPInfo) shadowhook.Response {
	cfg := p.Config()
	prober, creds, _, _ := p.sources()
	ctx, cancel := context.WithTimeout(ctx, max(cfg.Budget-answerMargin, answerMargin))
	defer cancel()

	resp := shadowhook.Response{Status: shadowhook.StatusOK, Sandbox: string(sandboxcheck.ReadinessUnknown)}
	if p.verdicts != nil {
		if v, ok := p.verdicts(job.ID); ok {
			resp.Sandbox = string(v.Ready)
		}
	}

	inputs := hookInputs(job, prober)
	p.stats.inputs.Add(int64(len(inputs)))
	hint, source := shadowhook.EPLocationHint(ep, cfg.LocationAttrs)
	resp.LocationSource = source

	// The job's credentials, read once, on first need.
	var credOnce sync.Once
	var jobCreds []sandboxcheck.Credential
	tokenFor := func(ns sandboxcheck.NamespaceInfo, in sandboxcheck.InputURL) (string, bool) {
		if !ns.RequireToken {
			return "", true
		}
		credOnce.Do(func() {
			if creds == nil {
				return
			}
			var err error
			jobCreds, err = creds.Credentials(job.Owner, sandboxcheck.ParseServices(job.OAuthServices))
			if err != nil {
				p.debugf("shadow hook: credentials of job %s unreadable: %v", job.ID, err)
			}
		})
		tok := sandboxcheck.ChooseToken(jobCreds, in.TokenName, ns, in.Path, p.now())
		return tok, tok != ""
	}

	st := &reqState{
		sums:     make([][]shadowhook.Checksum, len(inputs)),
		sumAt:    make([]time.Time, len(inputs)),
		sumDone:  make([]chan struct{}, len(inputs)),
		pins:     map[string][]string{},
		observed: make([]map[string][]shadowhook.Checksum, len(inputs)),
	}
	var wg sync.WaitGroup

	// Origin checksums, a few objects at a time.
	workers := make(chan struct{}, checksumWorkers)
	for i := range inputs {
		st.sumDone[i] = make(chan struct{})
	}
	for i, hi := range inputs {
		wg.Go(func() {
			defer close(st.sumDone[i])
			select {
			case workers <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-workers }()
			vals, at := p.checksum(ctx, job.Owner, hi, tokenFor)
			st.mu.Lock()
			st.sums[i], st.sumAt[i] = vals, at
			st.mu.Unlock()
		})
	}

	// Caches, then their pins and prestages.
	wg.Go(func() {
		caches, listed, nsFor := p.chooseCaches(ctx, inputs, hint, cfg.Caches, ep)
		// A cache the director listed for any input may be contacted without
		// a token (TLS handshake); input i's token goes only to caches listed
		// for input i.
		contactable := map[string]bool{}
		for _, l := range listed {
			for c := range l {
				contactable[c] = true
			}
		}
		st.mu.Lock()
		st.caches = caches
		for _, c := range caches {
			if contactable[c] {
				st.chosen++
			}
		}
		st.mu.Unlock()

		localPins := epLocalPins(ep)
		for _, c := range caches {
			hp := shadowhook.CacheHostPort(c)
			if !contactable[c] {
				if pins, ok := localPins[hp]; ok {
					st.mu.Lock()
					st.pins[hp] = pins
					st.mu.Unlock()
				}
				continue
			}
			wg.Go(func() {
				if pins := p.cachePins(ctx, hp); len(pins) > 0 {
					st.mu.Lock()
					st.pins[hp] = pins
					st.mu.Unlock()
				}
			})
		}

		for i, hi := range inputs {
			ns, ok := nsFor[i]
			if !ok {
				continue
			}
			token, ok := tokenFor(ns, hi.in)
			if !ok {
				continue
			}
			for _, c := range caches {
				if !listed[i][c] {
					continue
				}
				st.mu.Lock()
				st.planned++
				capped := st.started >= maxPrestagesPerJob
				st.mu.Unlock()
				if capped {
					p.stats.prestagesSkipped.Add(1)
					continue
				}
				staged := make(chan bool, 1)
				if !p.startPrestage(ctx, c, hi.in, token, func(ok bool) { staged <- ok }) {
					continue
				}
				st.mu.Lock()
				st.started++
				st.mu.Unlock()
				wg.Go(func() {
					var ok bool
					select {
					case ok = <-staged:
					case <-ctx.Done():
						return
					}
					if !ok {
						return
					}
					st.mu.Lock()
					st.finished++
					st.mu.Unlock()
					p.checkCacheDigest(ctx, st, i, hi, c, token)
				})
			}
		}
	})

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		resp.Status = shadowhook.StatusPartial
		p.stats.budgetExpired.Add(1)
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.caches) > 0 {
		resp.Caches = append([]string(nil), st.caches...)
		resp.DirectorFallback = true
		resp.CachesChosen = st.chosen
		p.stats.cachesChosen.Add(int64(st.chosen))
		for _, c := range st.caches {
			hp := shadowhook.CacheHostPort(c)
			if pins := st.pins[hp]; len(pins) > 0 {
				resp.Pins = append(resp.Pins, shadowhook.CachePins{HostPort: hp, Pins: pins})
			}
		}
	}
	emitted := map[string]bool{} // one entry per object key, as the plugin keys them
	for i, hi := range inputs {
		if len(st.sums[i]) == 0 || !p.isFresh(st.sumAt[i]) || emitted[hi.key] {
			continue
		}
		emitted[hi.key] = true
		resp.Checksums = append(resp.Checksums, shadowhook.ObjectChecksums{URL: hi.raw, Values: st.sums[i]})
		for _, obs := range st.observed[i] {
			if differs(st.sums[i], obs) {
				resp.CacheMismatches++
			}
		}
		if shadowhook.ProvableMismatch(st.sums[i], resp.Caches, resp.DirectorFallback, st.observed[i]) {
			resp.Status = shadowhook.StatusFailed
			resp.Message = fmt.Sprintf("pelican-man: every cache the job may use serves %s with a checksum other than the origin's", hi.raw)
		}
	}
	p.stats.cacheMismatches.Add(int64(resp.CacheMismatches))
	p.stats.checksumsReported.Add(int64(len(resp.Checksums)))
	if resp.Status == shadowhook.StatusFailed {
		p.stats.failuresIssued.Add(1)
		p.infof("shadow hook: failing the start of job %s: %s", job.ID, resp.Message)
	}
	switch {
	case st.started == 0:
		resp.Prestage = shadowhook.PrestageSkipped
	case st.finished == st.planned:
		resp.Prestage = shadowhook.PrestageDone
	default:
		resp.Prestage = shadowhook.PrestagePartial
	}
	resp.PrestageStarted, resp.PrestageCompleted = st.started, st.finished
	return resp
}

// checkCacheDigest asks a cache that has prestaged an object for its
// checksum, once the origin's is known, and records what it reported.
func (p *Preparer) checkCacheDigest(ctx context.Context, st *reqState, i int, hi hookInput, cache, token string) {
	select {
	case <-st.sumDone[i]:
	case <-ctx.Done():
		return
	}
	st.mu.Lock()
	known := len(st.sums[i]) > 0
	st.mu.Unlock()
	if !known || !p.take(ctx) {
		return
	}
	u, err := url.Parse(cache)
	if err != nil {
		return
	}
	u.Path = hi.in.Path
	vals, err := headDigest(ctx, p.cacheClient, u.String(), token)
	if err != nil {
		p.debugf("shadow hook: checksum of %s at cache %s: %v", hi.in.Key, cache, err)
		return
	}
	st.mu.Lock()
	if st.observed[i] == nil {
		st.observed[i] = map[string][]shadowhook.Checksum{}
	}
	st.observed[i][cache] = vals
	st.mu.Unlock()
}

// differs reports whether two checksum lists disagree on a shared algorithm.
func differs(a, b []shadowhook.Checksum) bool {
	_, conflict := intersect(a, b)
	return conflict
}

// chooseCaches returns the caches for the job, EP-local caches first, then
// up to n chosen from the director's order for each input's namespace as
// seen from hint (rank by rank across namespaces, namespaces with more inputs
// first). listed[i] holds the caches the director listed for input i's
// namespace and federation: only those are sent requests about input i --
// an EP-advertised cache the federation does not list is never sent a
// request or a token. nsFor gives each input's namespace when the director
// answered for it. Without a hint no cache is chosen.
func (p *Preparer) chooseCaches(ctx context.Context, inputs []hookInput, hint string, n int, ep shadowhook.EPInfo) (caches []string, listed []map[string]bool, nsFor map[int]sandboxcheck.NamespaceInfo) {
	listed = make([]map[string]bool, len(inputs))
	nsFor = map[int]sandboxcheck.NamespaceInfo{}
	var locals []string
	if v, ok := shadowhook.MachineAttrValue(ep, shadowhook.MachineLocalCaches); ok {
		locals = shadowhook.ParseCacheList(v)
		if len(locals) > maxLocalCaches {
			locals = locals[:maxLocalCaches]
		}
	}
	if hint == "" {
		return locals, listed, nsFor
	}

	type group struct {
		order  []string
		inputs int
		first  int
	}
	groups := map[string]*group{}
	for i, hi := range inputs {
		e, ok := p.sortedCaches(ctx, hi.in, hint)
		if !ok {
			continue
		}
		nsFor[i] = e.ns
		listed[i] = map[string]bool{}
		for _, c := range e.caches {
			listed[i][c] = true
		}
		if !e.honored {
			continue
		}
		g := groups[e.prefix]
		if g == nil {
			g = &group{order: e.caches, first: i}
			groups[e.prefix] = g
		}
		g.inputs++
	}
	ordered := make([]*group, 0, len(groups))
	for _, g := range groups {
		ordered = append(ordered, g)
	}
	sort.Slice(ordered, func(a, b int) bool {
		if ordered[a].inputs != ordered[b].inputs {
			return ordered[a].inputs > ordered[b].inputs
		}
		return ordered[a].first < ordered[b].first
	})

	seen := map[string]bool{}
	for _, c := range locals {
		seen[c] = true
		caches = append(caches, c)
	}
	picked := 0
	for rank := 0; picked < n; rank++ {
		more := false
		for _, g := range ordered {
			if rank >= len(g.order) {
				continue
			}
			more = true
			c := g.order[rank]
			if seen[c] || picked >= n {
				continue
			}
			seen[c] = true
			caches = append(caches, c)
			picked++
		}
		if !more {
			break
		}
	}
	return caches, listed, nsFor
}

// epLocalPins reads the EP's PelicanLocalCachePins; a malformed value is
// ignored whole, as the plugin ignores a malformed PelicanCachePins.
func epLocalPins(ep shadowhook.EPInfo) map[string][]string {
	out := map[string][]string{}
	v, ok := shadowhook.MachineAttrValue(ep, shadowhook.MachineLocalCachePins)
	if !ok {
		return out
	}
	entries, err := shadowhook.ParsePins(v)
	if err != nil {
		return out
	}
	for _, e := range entries {
		out[e.HostPort] = e.Pins
	}
	return out
}
