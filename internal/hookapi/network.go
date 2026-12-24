package hookapi

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

const userAgent = "pelican-man-shadowhook"

// directorObjectPath is the director endpoint that redirects to a cache and
// lists the caches it sorted in its Link header.
const directorObjectPath = "/api/v1.0/director/object"

// prestagePath is the cache's prestage API.
const prestagePath = "/pelican/api/v1.0/prestage"

// originLocations returns the origins of an object, from the cache or one
// director lookup.
func (p *Preparer) originLocations(ctx context.Context, in sandboxcheck.InputURL) (sandboxcheck.OriginLocations, bool) {
	prober, _, _, _ := p.sources()
	key := objectKey(prober, in)
	if key == "" {
		return sandboxcheck.OriginLocations{}, false
	}
	get := func() (originEntry, bool) {
		p.cacheMu.Lock()
		defer p.cacheMu.Unlock()
		e, ok := p.origins[key]
		if !ok || !p.now().Before(e.expires) {
			return originEntry{}, false
		}
		return e, true
	}
	if e, ok := get(); ok {
		return e.loc, e.ok
	}
	if !p.discover(ctx, in) {
		return sandboxcheck.OriginLocations{}, false
	}
	p.dedupe(ctx, "o|"+key, func() {
		if _, ok := get(); ok || !p.take(ctx) {
			return
		}
		start := p.now()
		loc, err := prober.LocateOrigins(ctx, in)
		ttl := p.Config().ChecksumTTL
		if err != nil {
			ttl = min(ttl, failureTTL)
			p.debugf("shadow hook: origin lookup for %s: %v", in.Key, err)
		}
		p.cacheMu.Lock()
		prune(p.origins, start, func(e originEntry) time.Time { return e.expires }, maxOriginEntries)
		p.origins[key] = originEntry{loc: loc, ok: err == nil, expires: start.Add(ttl)}
		p.cacheMu.Unlock()
	})
	if e, ok := get(); ok {
		return e.loc, e.ok
	}
	return sandboxcheck.OriginLocations{}, false
}

// discover makes sure the input's federation discovery document is cached
// by the prober, fetching it once (one rate-limit token) when it is not.
func (p *Preparer) discover(ctx context.Context, in sandboxcheck.InputURL) bool {
	prober, _, _, _ := p.sources()
	fed := prober.FederationKey(in)
	if fed == "" {
		return false
	}
	known := func() bool {
		p.cacheMu.Lock()
		defer p.cacheMu.Unlock()
		exp, ok := p.discovered[fed]
		return ok && p.now().Before(exp)
	}
	if known() {
		return true
	}
	p.dedupe(ctx, "d|"+fed, func() {
		if known() || !p.take(ctx) {
			return
		}
		start := p.now()
		if _, err := prober.DirectorEndpoint(ctx, in); err != nil {
			p.debugf("shadow hook: federation discovery for %s: %v", in.Key, err)
			return
		}
		p.cacheMu.Lock()
		// Within the prober's own discovery lifetime, so a cached answer here
		// means the prober has one too.
		p.discovered[fed] = start.Add(min(prober.DiscoveryTTL/2, discoveryTTL))
		p.cacheMu.Unlock()
	})
	return known()
}

// checksum returns the origin checksums of an object and when they were
// observed, or nil. Every origin the director lists is asked (HEAD with
// Want-Digest); a value is kept only for an algorithm every origin reports,
// and nothing is kept if any origin disagrees, the origin list is not
// complete, or an origin reports nothing. Results are shared per (object,
// owner for protected namespaces) for ChecksumTTL.
func (p *Preparer) checksum(ctx context.Context, owner string, hi hookInput, tokenFor func(sandboxcheck.NamespaceInfo, sandboxcheck.InputURL) (string, bool)) ([]shadowhook.Checksum, time.Time) {
	loc, ok := p.originLocations(ctx, hi.in)
	if !ok || !loc.Complete || len(loc.URLs) == 0 {
		return nil, time.Time{}
	}
	token, key := "", hi.key+"|"
	if loc.Namespace.RequireToken {
		if token, ok = tokenFor(loc.Namespace, hi.in); !ok {
			return nil, time.Time{}
		}
		key += owner
	}
	get := func() (sumEntry, bool) {
		p.cacheMu.Lock()
		defer p.cacheMu.Unlock()
		e, ok := p.sums[key]
		if !ok || !p.now().Before(e.expires) {
			return sumEntry{}, false
		}
		return e, true
	}
	if e, ok := get(); ok {
		return p.fresh(e)
	}
	p.dedupe(ctx, "c|"+key, func() {
		if _, ok := get(); ok {
			return
		}
		start := p.now()
		prober, _, _, _ := p.sources()
		var agreed []shadowhook.Checksum
		for i, u := range loc.URLs {
			if !p.take(ctx) {
				return // nothing learned; not cached
			}
			vals, err := headDigest(ctx, prober.Client, u, token)
			if err != nil {
				p.debugf("shadow hook: checksum of %s at an origin: %v", hi.in.Key, err)
				agreed = nil
				break
			}
			if i == 0 {
				agreed = vals
				continue
			}
			var conflict bool
			agreed, conflict = intersect(agreed, vals)
			if conflict {
				p.infof("shadow hook: origins of %s report different checksums; none is used", hi.in.Key)
				agreed = nil
				break
			}
		}
		ttl := p.Config().ChecksumTTL
		if len(agreed) == 0 {
			ttl = min(ttl, failureTTL)
			p.stats.checksumLookupsFailed.Add(1)
		} else {
			p.stats.checksums.Add(1)
		}
		p.cacheMu.Lock()
		prune(p.sums, start, func(e sumEntry) time.Time { return e.expires }, maxSumEntries)
		p.sums[key] = sumEntry{values: agreed, at: start, expires: start.Add(ttl)}
		p.cacheMu.Unlock()
	})
	if e, ok := get(); ok {
		return p.fresh(e)
	}
	return nil, time.Time{}
}

// fresh returns an entry's checksums only while they are younger than the
// checksum TTL.
func (p *Preparer) fresh(e sumEntry) ([]shadowhook.Checksum, time.Time) {
	if len(e.values) == 0 || !p.isFresh(e.at) {
		return nil, time.Time{}
	}
	return e.values, e.at
}

func (p *Preparer) isFresh(at time.Time) bool {
	return !at.IsZero() && p.now().Sub(at) < p.Config().ChecksumTTL
}

// intersect keeps the algorithms both lists report; conflict is set when one
// of them has different values.
func intersect(a, b []shadowhook.Checksum) ([]shadowhook.Checksum, bool) {
	var out []shadowhook.Checksum
	for _, x := range a {
		for _, y := range b {
			if x.Alg != y.Alg {
				continue
			}
			if x.Value != y.Value {
				return nil, true
			}
			out = append(out, x)
		}
	}
	return out, false
}

// headDigest asks a server for an object's checksums: HEAD with Want-Digest,
// presenting token when non-empty, redirects not followed.
func headDigest(ctx context.Context, client *http.Client, target, token string) ([]shadowhook.Checksum, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, target, nil)
	if err != nil {
		return nil, err
	}
	if req.URL.Scheme != "https" {
		return nil, errors.New("not https")
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Want-Digest", shadowhook.WantDigest())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, unwrap(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("HEAD returned " + resp.Status)
	}
	vals := shadowhook.ParseDigest(resp.Header.Values("Digest"))
	if len(vals) == 0 {
		return nil, errors.New("no usable Digest")
	}
	return vals, nil
}

// sortedCaches returns the director's cache order for the object's
// namespace as seen from hint, from the cache or one director request. The
// namespace comes from the object's origin lookup; an entry is reused only
// for objects of exactly that namespace, so an object in a nested namespace
// gets its own. While the namespace is unknown, the entry is per object.
func (p *Preparer) sortedCaches(ctx context.Context, in sandboxcheck.InputURL, hint string) (sortEntry, bool) {
	prober, _, _, _ := p.sources()
	fed := prober.FederationKey(in)
	if fed == "" {
		return sortEntry{}, false
	}
	scope := "obj:" + in.Path
	if loc, ok := p.originLocations(ctx, in); ok && loc.Namespace.Namespace != "" {
		scope = "ns:" + loc.Namespace.Namespace
	}
	key := fed + "|" + hint + "|" + scope
	find := func() (sortEntry, bool) {
		p.cacheMu.Lock()
		defer p.cacheMu.Unlock()
		e, ok := p.sorts[key]
		if !ok || !p.now().Before(e.expires) {
			return sortEntry{}, false
		}
		return e, true
	}
	if e, ok := find(); ok {
		return e, e.ok
	}
	if !p.discover(ctx, in) {
		return sortEntry{}, false
	}
	p.dedupe(ctx, "s|"+key, func() {
		if _, ok := find(); ok || !p.take(ctx) {
			return
		}
		start := p.now()
		e := p.querySort(ctx, prober, in, hint)
		ttl := sortTTL
		if !e.ok {
			ttl = failureTTL
		}
		e.expires = start.Add(ttl)
		p.cacheMu.Lock()
		prune(p.sorts, start, func(e sortEntry) time.Time { return e.expires }, maxSortEntries)
		p.sorts[key] = e
		p.cacheMu.Unlock()
	})
	if e, ok := find(); ok {
		return e, e.ok
	}
	return sortEntry{}, false
}

// querySort asks the director's cache endpoint for the object with the
// location hint, without following the redirect. The order is used only when
// the director says it applied the hint: an X-Pelican-Client-Location-Applied
// response header, or, from a director not yet seen sending that header, a
// locationHint in the X-Pelican-Debug body.
func (p *Preparer) querySort(ctx context.Context, prober *sandboxcheck.Prober, in sandboxcheck.InputURL, hint string) sortEntry {
	fail := sortEntry{prefix: in.Path}
	director, err := prober.DirectorEndpoint(ctx, in)
	if err != nil {
		p.debugf("shadow hook: director for %s: %v", in.Key, err)
		return fail
	}
	target, err := url.Parse(director)
	if err != nil {
		return fail
	}
	target.Path = strings.TrimSuffix(target.Path, "/") + directorObjectPath + in.Path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return fail
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("X-Pelican-Client-Location", hint)
	wantDebug := !p.sendsAppliedHeader(director)
	if wantDebug {
		req.Header.Set("X-Pelican-Debug", "true")
	}
	resp, err := prober.Client.Do(req)
	if err != nil {
		p.debugf("shadow hook: director cache lookup for %s: %v", in.Key, unwrap(err))
		return fail
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 300 || resp.StatusCode >= 400 {
		p.debugf("shadow hook: director cache lookup for %s returned %d", in.Key, resp.StatusCode)
		return fail
	}
	loc, err := resp.Request.URL.Parse(resp.Header.Get("Location"))
	if err != nil || resp.Header.Get("Location") == "" {
		return fail
	}
	e := sortEntry{prefix: in.Path, ok: true}
	if ns, ok := sandboxcheck.ParseNamespace(resp.Header); ok {
		e.ns = ns
		e.prefix = ns.Namespace
	} else {
		e.ns = sandboxcheck.NamespaceInfo{Namespace: in.Path, RequireToken: true}
	}
	urls, _ := sandboxcheck.LinkTargets(loc, resp.Header.Values("Link"))
	seen := map[string]bool{}
	for _, u := range urls {
		if c, ok := shadowhook.CacheBase(u); ok && !seen[c] {
			seen[c] = true
			e.caches = append(e.caches, c)
		}
	}
	if applied := strings.TrimSpace(resp.Header.Get(appliedHeader)); applied != "" {
		p.cacheMu.Lock()
		p.appliedHeader[director] = p.now()
		p.cacheMu.Unlock()
		e.honored = true
		if applied != hint {
			p.debugf("shadow hook: the director applied location %q for hint %q", applied, hint)
		}
	} else if wantDebug && debugHintApplied(body) {
		e.honored = true
	} else {
		p.stats.hintNotHonored.Add(1)
		p.debugf("shadow hook: the director did not report sorting %s for the location hint; no caches chosen from it", e.prefix)
	}
	return e
}

// appliedHeader is the director's confirmation that it sorted for the
// X-Pelican-Client-Location hint.
const appliedHeader = "X-Pelican-Client-Location-Applied"

// sendsAppliedHeader reports whether director sent appliedHeader within
// appliedHeaderTTL.
func (p *Preparer) sendsAppliedHeader(director string) bool {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	at, ok := p.appliedHeader[director]
	return ok && p.now().Sub(at) < appliedHeaderTTL
}

// debugHintApplied reports whether an X-Pelican-Debug body shows the
// director used a location hint.
func debugHintApplied(body []byte) bool {
	var dbg struct {
		ClientInfo struct {
			LocationHint string `json:"locationHint"`
		} `json:"clientInfo"`
	}
	return json.Unmarshal(body, &dbg) == nil && dbg.ClientInfo.LocationHint != ""
}

// cachePins returns the TLS key pins of a cache, from the cache or one
// handshake.
func (p *Preparer) cachePins(ctx context.Context, hostPort string) []string {
	get := func() (pinEntry, bool) {
		p.cacheMu.Lock()
		defer p.cacheMu.Unlock()
		e, ok := p.pins[hostPort]
		if !ok || !p.now().Before(e.expires) {
			return pinEntry{}, false
		}
		return e, true
	}
	if e, ok := get(); ok {
		return e.pins
	}
	p.dedupe(ctx, "p|"+hostPort, func() {
		if _, ok := get(); ok || !p.take(ctx) {
			return
		}
		start := p.now()
		pins, err := p.handshakePins(ctx, hostPort)
		ttl := pinTTL
		if err != nil {
			ttl = failureTTL
			p.debugf("shadow hook: TLS handshake with %s: %v", hostPort, err)
		} else {
			p.stats.pinsCaptured.Add(1)
		}
		p.cacheMu.Lock()
		prune(p.pins, start, func(e pinEntry) time.Time { return e.expires }, maxPinEntries)
		p.pins[hostPort] = pinEntry{pins: pins, expires: start.Add(ttl)}
		p.cacheMu.Unlock()
	})
	e, _ := get()
	return e.pins
}

// handshakePins verifies the cache's certificate as usual and returns the
// pins of the leaf and of its issuer, so the pins survive a leaf rotation.
func (p *Preparer) handshakePins(ctx context.Context, hostPort string) ([]string, error) {
	host, _, err := net.SplitHostPort(hostPort)
	if err != nil {
		return nil, err
	}
	d := tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 10 * time.Second},
		Config:    &tls.Config{ServerName: host, RootCAs: p.rootCAs, MinVersion: tls.VersionTLS12},
	}
	hctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := d.DialContext(hctx, "tcp", hostPort)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	cs := conn.(*tls.Conn).ConnectionState()
	if len(cs.VerifiedChains) == 0 || len(cs.VerifiedChains[0]) == 0 {
		return nil, errors.New("no verified chain")
	}
	chain := cs.VerifiedChains[0]
	pins := []string{shadowhook.SPKIPin(chain[0].RawSubjectPublicKeyInfo)}
	if len(chain) > 1 {
		if pin := shadowhook.SPKIPin(chain[1].RawSubjectPublicKeyInfo); pin != pins[0] {
			pins = append(pins, pin)
		}
	}
	return pins, nil
}

// startPrestage asks a cache to prestage an object. It returns false without
// a request when the prestage cap is reached or no rate-limit token comes
// before ctx's deadline. Otherwise the prestage runs on the long-lived
// context, bounded by prestageMaxDuration, and done reports its outcome.
func (p *Preparer) startPrestage(ctx context.Context, cache string, in sandboxcheck.InputURL, token string, done func(bool)) bool {
	_, _, _, sem := p.sources()
	select {
	case sem <- struct{}{}:
	default:
		p.stats.prestagesSkipped.Add(1)
		return false
	}
	if !p.take(ctx) {
		<-sem
		p.stats.prestagesSkipped.Add(1)
		return false
	}
	p.stats.prestagesStarted.Add(1)
	go func() {
		defer func() { <-sem }()
		pctx, cancel := context.WithTimeout(p.bg, prestageMaxDuration)
		defer cancel()
		err := p.prestage(pctx, cache, in.Path, token)
		if err == nil {
			p.stats.prestagesCompleted.Add(1)
		} else {
			p.debugf("shadow hook: prestage of %s at %s: %v", in.Key, cache, err)
		}
		done(err == nil)
	}()
	return true
}

// prestage runs one prestage request to completion: GET
// <cache>/pelican/api/v1.0/prestage?path=<path>, reading the streamed
// "status:" lines until "success:" or "failure:".
func (p *Preparer) prestage(ctx context.Context, cache, objPath, token string) error {
	u, err := url.Parse(cache)
	if err != nil {
		return err
	}
	u.Path = prestagePath
	u.RawQuery = url.Values{"path": {objPath}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", userAgent)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := p.cacheClient.Do(req)
	if err != nil {
		return unwrap(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errors.New("prestage returned " + resp.Status)
	}
	sc := bufio.NewScanner(io.LimitReader(resp.Body, 16<<20))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(line, "success:"):
			return nil
		case strings.HasPrefix(line, "failure:"):
			return errors.New("cache reported " + line)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return errors.New("prestage response ended without a result")
}

func unwrap(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}
