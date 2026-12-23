package sandboxcheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultOSDFDiscoveryURL is where osdf:// and stash:// URLs find their
// director.
const DefaultOSDFDiscoveryURL = "https://osg-htc.org"

// outcome classifies one network observation.
type outcome int

const (
	// outcomeTransient: no conclusion (timeout, 5xx, DNS, TLS, unexpected
	// status). Never a reason to hold; retried soon.
	outcomeTransient outcome = iota
	// outcomeRedirect: the director named the origins for the object.
	outcomeRedirect
	// outcomeOK: an origin returned data.
	outcomeOK
	// outcomeNotFound: an origin (or, for a round, every origin) answered 404.
	outcomeNotFound
	// outcomeDenied: an origin (or every origin) refused the credential.
	outcomeDenied
	// outcomeUndecidable: the object cannot be checked from here (federation
	// not allowed, no origin accepting direct reads, non-https origin, a
	// director verdict not confirmed at an origin). Never a reason to hold;
	// rechecked after the TTL.
	outcomeUndecidable
)

// directorResult is what one director lookup established.
type directorResult struct {
	outcome   outcome
	namespace NamespaceInfo
	// origins are the https origin URLs to read, the redirect target first.
	origins []string
	// complete is set when origins is every origin the director knows for
	// the namespace: it sent a Link header listing fewer than its limit, all
	// https. Only then can "every origin" mean every origin.
	complete bool
	// detail is a fixed description plus status code, safe to advertise.
	detail string
	// debug carries server-supplied text, for the debug log only.
	debug string
}

// probeResult is what one 1-byte read established.
type probeResult struct {
	outcome outcome
	status  int
	// detail is fixed text; debug may name the origin and the error.
	detail string
	debug  string
}

// directorNotFoundMarker is the director's message when every origin it
// asked reported the object absent. It comes from stat timeouts that are not
// counted, from a per-origin negative cache, and from origins that do not
// serve direct reads, so it is never taken as a verdict.
const directorNotFoundMarker = "No sources reported possession of the object"

// maxOrigins is the most servers the director lists in a redirect
// (serverResLimit). A list this long may be truncated.
const maxOrigins = 6

// directorOriginPath is the director endpoint that redirects to an origin.
// The bare object path would redirect to a cache, whose 404 is not
// authoritative (a stale negative entry, or a failure to locate the origin).
const directorOriginPath = "/api/v1.0/director/origin"

// directReadQuery restricts the director to origins whose server and
// namespace both advertise the DirectReads capability; with none it answers
// 405. Only such origins serve end clients, so their 401/403 is about the
// credential. skipstat stops the director from consulting origins (and its
// cache of their answers) before redirecting, so it lists every origin of the
// namespace and never answers 404 for the object itself.
const directReadQuery = "directread&skipstat"

// Prober talks to Pelican directors and origins with plain net/http. It
// contacts only federations whose discovery host is allowed, and only over
// https.
type Prober struct {
	// Client must not follow redirects; NewProber's does not.
	Client *http.Client
	// OSDFDiscoveryURL is the federation root for osdf:// and stash:// URLs.
	OSDFDiscoveryURL string
	// DiscoveryTTL is how long a federation's director endpoint is cached.
	DiscoveryTTL time.Duration
	// UserAgent is sent on every request.
	UserAgent string

	allowed map[string]bool

	mu        sync.Mutex
	discovery map[string]discoveryEntry
}

type discoveryEntry struct {
	endpoint string
	expires  time.Time
}

// NewProber returns a prober with a 10s per-request timeout that never follows
// redirects. federations lists the discovery hosts it may contact (host or
// URL; port 443 implied); empty means only the host of osdfDiscoveryURL.
func NewProber(osdfDiscoveryURL string, federations []string) *Prober {
	if osdfDiscoveryURL == "" {
		osdfDiscoveryURL = DefaultOSDFDiscoveryURL
	}
	osdfDiscoveryURL = strings.TrimSuffix(osdfDiscoveryURL, "/")
	if len(federations) == 0 {
		federations = []string{osdfDiscoveryURL}
	}
	allowed := map[string]bool{}
	for _, f := range federations {
		if h := NormalizeFederationHost(f); h != "" {
			allowed[h] = true
		}
	}
	return &Prober{
		Client: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		OSDFDiscoveryURL: osdfDiscoveryURL,
		DiscoveryTTL:     time.Hour,
		UserAgent:        "pelican-man-sandboxcheck",
		allowed:          allowed,
		discovery:        map[string]discoveryEntry{},
	}
}

// NormalizeFederationHost reduces a host, host:port or URL to the lowercase
// host[:port] form the allowlist compares, dropping a :443 port.
func NormalizeFederationHost(s string) string {
	s = strings.TrimSpace(s)
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return ""
		}
		s = u.Host
	}
	s = strings.ToLower(strings.TrimSuffix(s, "/"))
	return strings.TrimSuffix(s, ":443")
}

// federationRoot is the https discovery base for an input, or a reason it
// may not be contacted.
func (p *Prober) federationRoot(in InputURL) (string, string) {
	root := p.OSDFDiscoveryURL
	if in.Scheme == "pelican" {
		root = "https://" + in.Host
	}
	u, err := url.Parse(root)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return "", "the federation discovery URL is not https"
	}
	host := NormalizeFederationHost(u.Host)
	if !p.allowed[host] {
		return "", fmt.Sprintf("federation %s is not in the allowed federations", host)
	}
	return root, ""
}

// precheck reports, without network access, why an input cannot be checked.
func (p *Prober) precheck(in InputURL) (directorResult, bool) {
	if _, why := p.federationRoot(in); why != "" {
		return directorResult{outcome: outcomeUndecidable, detail: why}, false
	}
	return directorResult{}, true
}

// directorFor returns the director endpoint of the input's federation, from
// <root>/.well-known/pelican-configuration.
func (p *Prober) directorFor(ctx context.Context, root string, now time.Time) (string, error) {
	p.mu.Lock()
	if e, ok := p.discovery[root]; ok && now.Before(e.expires) {
		p.mu.Unlock()
		return e.endpoint, nil
	}
	p.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, root+"/.well-known/pelican-configuration", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", p.UserAgent)
	resp, err := p.Client.Do(req)
	if err != nil {
		return "", &discoveryError{msg: "federation discovery failed (unreachable or timed out)", debug: unwrapURLError(err).Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("federation discovery returned %d", resp.StatusCode)
	}
	var doc struct {
		DirectorEndpoint string `json:"director_endpoint"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc); err != nil {
		return "", errors.New("federation discovery returned an unreadable document")
	}
	u, err := url.Parse(strings.TrimSuffix(doc.DirectorEndpoint, "/"))
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return "", errors.New("federation discovery named no https director")
	}
	u.RawQuery, u.Fragment = "", ""
	endpoint := u.String()
	p.mu.Lock()
	for k, e := range p.discovery {
		if !now.Before(e.expires) {
			delete(p.discovery, k)
		}
	}
	p.discovery[root] = discoveryEntry{endpoint: endpoint, expires: now.Add(p.DiscoveryTTL)}
	p.mu.Unlock()
	return endpoint, nil
}

// lookup asks the director which origin holds the object:
// GET <director>/api/v1.0/director/origin<path>?directread, without following
// the redirect. No credential is sent: the director needs none to redirect,
// and it would copy one into the Location.
func (p *Prober) lookup(ctx context.Context, in InputURL, now time.Time) directorResult {
	root, why := p.federationRoot(in)
	if why != "" {
		return directorResult{outcome: outcomeUndecidable, detail: why}
	}
	director, err := p.directorFor(ctx, root, now)
	if err != nil {
		res := directorResult{outcome: outcomeTransient, detail: err.Error()}
		var de *discoveryError
		if errors.As(err, &de) {
			res.detail, res.debug = de.msg, de.debug
		}
		return res
	}
	target, err := url.Parse(director)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: "unparsable director endpoint"}
	}
	target.Path = strings.TrimSuffix(target.Path, "/") + directorOriginPath + in.Path
	target.RawQuery = directReadQuery

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: err.Error()}
	}
	req.Header.Set("User-Agent", p.UserAgent)
	resp, err := p.Client.Do(req)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: "director unreachable or timed out", debug: fmt.Sprintf("director %s: %v", target.Host, unwrapURLError(err))}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	debug := ""
	if resp.StatusCode < 300 || resp.StatusCode >= 400 {
		debug = fmt.Sprintf("%q", truncate(directorMessage(body), 300))
	}

	switch {
	case resp.StatusCode == http.StatusNotFound:
		if strings.Contains(directorMessage(body), directorNotFoundMarker) {
			return directorResult{outcome: outcomeUndecidable, detail: "the director reported that no origin has the object (not confirmed at an origin)", debug: debug}
		}
		return directorResult{outcome: outcomeTransient, detail: "director returned 404 without an object verdict", debug: debug}
	case resp.StatusCode == http.StatusMethodNotAllowed:
		return directorResult{outcome: outcomeUndecidable, detail: "no origin for the namespace accepts direct reads (director returned 405)", debug: debug}
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		// No credential was sent, so a refusal says nothing about the job's.
		return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director returned %d", resp.StatusCode), debug: debug}
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		loc := resp.Header.Get("Location")
		if loc == "" {
			return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director returned %d without a Location", resp.StatusCode)}
		}
		locURL, err := resp.Request.URL.Parse(loc)
		if err != nil {
			return directorResult{outcome: outcomeTransient, detail: "director returned an unparsable Location"}
		}
		if locURL.Scheme != "https" {
			return directorResult{outcome: outcomeUndecidable, detail: "director redirected to a non-https origin"}
		}
		ns, ok := parseNamespaceHeaders(resp.Header)
		if !ok {
			return directorResult{outcome: outcomeTransient, detail: "director response has no X-Pelican-Namespace"}
		}
		origins, complete := originList(locURL, resp.Header.Values("Link"))
		return directorResult{outcome: outcomeRedirect, namespace: ns, origins: origins, complete: complete}
	default:
		return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director returned %d", resp.StatusCode), debug: debug}
	}
}

// probe reads one byte of the object at location (the director's redirect to
// an origin), presenting token when non-empty. Redirects from the origin are
// not followed: a credential must not be forwarded, and an unauthenticated
// retry would make a 403 meaningless.
func (p *Prober) probe(ctx context.Context, location, token string) probeResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return probeResult{outcome: outcomeTransient, detail: "unusable origin URL", debug: err.Error()}
	}
	if req.URL.Scheme != "https" {
		return probeResult{outcome: outcomeUndecidable, detail: "origin is not https"}
	}
	req.Header.Set("User-Agent", p.UserAgent)
	req.Header.Set("Range", "bytes=0-0")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return probeResult{outcome: outcomeTransient, detail: "origin unreachable or timed out", debug: unwrapURLError(err).Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))

	res := probeResult{status: resp.StatusCode}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable:
		res.outcome = outcomeOK
	case http.StatusNotFound:
		res.outcome = outcomeNotFound
		res.detail = "origin returned 404"
	case http.StatusUnauthorized, http.StatusForbidden:
		res.outcome = outcomeDenied
		res.detail = fmt.Sprintf("origin returned %d", resp.StatusCode)
	default:
		res.outcome = outcomeTransient
		res.detail = fmt.Sprintf("origin returned %d", resp.StatusCode)
	}
	return res
}

// discoveryError is a discovery failure with fixed text and a debug detail.
type discoveryError struct{ msg, debug string }

func (e *discoveryError) Error() string { return e.msg }

// originList builds the origins to read from the redirect target and the
// director's Link header (RFC 6249 duplicates, ordered by pri). Each origin
// gets the redirect's query, so it sees the same request the target does.
func originList(loc *url.URL, links []string) ([]string, bool) {
	type link struct {
		u   *url.URL
		pri int
	}
	var entries []link
	for _, line := range links {
		for _, part := range strings.Split(line, ",") {
			part = strings.TrimSpace(part)
			start, end := strings.Index(part, "<"), strings.Index(part, ">")
			if start != 0 || end < 0 {
				continue
			}
			u, err := url.Parse(part[1:end])
			if err != nil {
				continue
			}
			pri := 1 << 30
			for _, param := range strings.Split(part[end+1:], ";") {
				if v, ok := strings.CutPrefix(strings.TrimSpace(param), "pri="); ok {
					if n, err := strconv.Atoi(v); err == nil {
						pri = n
					}
				}
			}
			entries = append(entries, link{u: u, pri: pri})
		}
	}
	sort.SliceStable(entries, func(a, b int) bool { return entries[a].pri < entries[b].pri })

	complete := len(entries) > 0 && len(entries) < maxOrigins
	same := func(a, b *url.URL) bool {
		return strings.EqualFold(a.Host, b.Host) && a.EscapedPath() == b.EscapedPath()
	}
	origins := []string{loc.String()}
	listed := false
	for _, e := range entries {
		if same(e.u, loc) {
			listed = true
			continue
		}
		if e.u.Scheme != "https" {
			complete = false
			continue
		}
		u := *e.u
		u.RawQuery = loc.RawQuery
		origins = append(origins, u.String())
	}
	if !listed {
		complete = false
	}
	if len(origins) > maxOrigins {
		origins = origins[:maxOrigins]
		complete = false
	}
	return origins, complete
}

// unwrapURLError drops the request URL from a client error; the error itself
// (timeout, DNS, TLS) is local.
func unwrapURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// directorMessage pulls "msg" out of the director's JSON error body.
func directorMessage(body []byte) string {
	var doc struct {
		Msg string `json:"msg"`
	}
	if json.Unmarshal(body, &doc) == nil && doc.Msg != "" {
		return doc.Msg
	}
	return strings.TrimSpace(string(body))
}

// parseNamespaceHeaders reads X-Pelican-Namespace, X-Pelican-Authorization and
// X-Pelican-Token-Generation.
func parseNamespaceHeaders(h http.Header) (NamespaceInfo, bool) {
	nsVals := headerKV(h.Values("X-Pelican-Namespace"))
	ns := nsVals["namespace"]
	if ns == "" {
		return NamespaceInfo{}, false
	}
	info := NamespaceInfo{Namespace: ns, RequireToken: true}
	if v, ok := nsVals["require-token"]; ok && strings.EqualFold(v, "false") {
		info.RequireToken = false
	}
	for _, line := range h.Values("X-Pelican-Authorization") {
		for _, part := range strings.Split(line, ",") {
			part = strings.TrimSpace(part)
			if iss, ok := strings.CutPrefix(part, "issuer="); ok && iss != "" {
				info.Issuers = append(info.Issuers, strings.TrimSpace(iss))
			}
		}
	}
	gen := headerKV(h.Values("X-Pelican-Token-Generation"))
	info.BasePath = gen["base-path"]
	return info, true
}

// headerKV parses "k=v, k2=v2" header values.
func headerKV(values []string) map[string]string {
	out := map[string]string{}
	for _, line := range values {
		for _, part := range strings.Split(line, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
			if ok {
				out[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
			}
		}
	}
	return out
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
