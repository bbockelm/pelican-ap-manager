package sandboxcheck

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	// status). Never a reason to hold.
	outcomeTransient outcome = iota
	// outcomeRedirect: the director named a server for the object.
	outcomeRedirect
	// outcomeOK: the object server returned data.
	outcomeOK
	// outcomeNotFound: a definitive 404 for the object.
	outcomeNotFound
	// outcomeDenied: the object server refused the credential (401/403).
	outcomeDenied
)

// directorResult is what one director lookup established.
type directorResult struct {
	outcome   outcome
	namespace NamespaceInfo
	location  string // redirect target; never logged in full
	detail    string
}

// probeResult is what one 1-byte read established.
type probeResult struct {
	outcome outcome
	status  int
	detail  string
}

// directorNotFoundMarker is the director's message when every origin it asked
// reported the object absent (its objectNotFoundErr). Other 404s from the
// director -- no origin advertising the namespace, no cache able to serve it --
// say nothing about the object and are transient here.
const directorNotFoundMarker = "No sources reported possession of the object"

// Prober talks to Pelican directors and object servers with plain net/http.
type Prober struct {
	// Client must not follow redirects; NewProber's does not.
	Client *http.Client
	// OSDFDiscoveryURL is the federation root for osdf:// and stash:// URLs.
	OSDFDiscoveryURL string
	// DiscoveryTTL is how long a federation's director endpoint is cached.
	DiscoveryTTL time.Duration
	// UserAgent is sent on every request.
	UserAgent string

	mu        sync.Mutex
	discovery map[string]discoveryEntry
}

type discoveryEntry struct {
	endpoint string
	expires  time.Time
}

// NewProber returns a prober with a 10s per-request timeout that never follows
// redirects.
func NewProber(osdfDiscoveryURL string) *Prober {
	if osdfDiscoveryURL == "" {
		osdfDiscoveryURL = DefaultOSDFDiscoveryURL
	}
	return &Prober{
		Client: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		OSDFDiscoveryURL: strings.TrimSuffix(osdfDiscoveryURL, "/"),
		DiscoveryTTL:     time.Hour,
		UserAgent:        "pelican-man-sandboxcheck",
		discovery:        map[string]discoveryEntry{},
	}
}

// federationRoot is the discovery base for an input.
func (p *Prober) federationRoot(in InputURL) string {
	if in.Scheme == "pelican" {
		return "https://" + in.Host
	}
	return p.OSDFDiscoveryURL
}

// directorFor returns the director endpoint of the input's federation, from
// <root>/.well-known/pelican-configuration.
func (p *Prober) directorFor(ctx context.Context, in InputURL, now time.Time) (string, error) {
	root := p.federationRoot(in)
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
		return "", fmt.Errorf("federation discovery at %s: %w", root, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("federation discovery at %s returned %d", root, resp.StatusCode)
	}
	var doc struct {
		DirectorEndpoint string `json:"director_endpoint"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc); err != nil {
		return "", fmt.Errorf("federation discovery at %s: %w", root, err)
	}
	if doc.DirectorEndpoint == "" {
		return "", fmt.Errorf("federation discovery at %s named no director", root)
	}
	endpoint := strings.TrimSuffix(doc.DirectorEndpoint, "/")
	p.mu.Lock()
	p.discovery[root] = discoveryEntry{endpoint: endpoint, expires: now.Add(p.DiscoveryTTL)}
	p.mu.Unlock()
	return endpoint, nil
}

// lookup asks the director where the object is: GET <director><path> without
// following the redirect. No credential is sent.
func (p *Prober) lookup(ctx context.Context, in InputURL, now time.Time) directorResult {
	director, err := p.directorFor(ctx, in, now)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: err.Error()}
	}
	target, err := url.Parse(director)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director endpoint %q: %v", director, err)}
	}
	target.Path = strings.TrimSuffix(target.Path, "/") + in.Path
	target.RawQuery = ""

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: err.Error()}
	}
	req.Header.Set("User-Agent", p.UserAgent)
	resp, err := p.Client.Do(req)
	if err != nil {
		return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director %s: %v", target.Host, err)}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

	switch {
	case resp.StatusCode == http.StatusNotFound:
		msg := directorMessage(body)
		if strings.Contains(msg, directorNotFoundMarker) {
			return directorResult{outcome: outcomeNotFound, detail: "director: no origin has the object"}
		}
		return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director returned 404 without an object verdict: %s", truncate(msg, 200))}
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		loc := resp.Header.Get("Location")
		if loc == "" {
			return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director returned %d without a Location", resp.StatusCode)}
		}
		locURL, err := resp.Request.URL.Parse(loc)
		if err != nil {
			return directorResult{outcome: outcomeTransient, detail: "director returned an unparsable Location"}
		}
		ns, ok := parseNamespaceHeaders(resp.Header)
		if !ok {
			return directorResult{outcome: outcomeTransient, detail: "director response has no X-Pelican-Namespace"}
		}
		return directorResult{outcome: outcomeRedirect, namespace: ns, location: locURL.String()}
	default:
		return directorResult{outcome: outcomeTransient, detail: fmt.Sprintf("director returned %d", resp.StatusCode)}
	}
}

// probe reads one byte of the object at location (the director's redirect),
// presenting token when non-empty. Redirects from the object server are not
// followed: a credential must not be forwarded, and an unauthenticated retry
// would make a 403 meaningless.
func (p *Prober) probe(ctx context.Context, location, token string) probeResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return probeResult{outcome: outcomeTransient, detail: err.Error()}
	}
	req.Header.Set("User-Agent", p.UserAgent)
	req.Header.Set("Range", "bytes=0-0")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return probeResult{outcome: outcomeTransient, detail: fmt.Sprintf("object server %s: %v", req.URL.Host, err)}
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))

	res := probeResult{status: resp.StatusCode}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable:
		res.outcome = outcomeOK
	case http.StatusNotFound:
		res.outcome = outcomeNotFound
		res.detail = fmt.Sprintf("object server %s returned 404", req.URL.Host)
	case http.StatusUnauthorized, http.StatusForbidden:
		res.outcome = outcomeDenied
		res.detail = fmt.Sprintf("object server %s returned %d", req.URL.Host, resp.StatusCode)
	default:
		res.outcome = outcomeTransient
		res.detail = fmt.Sprintf("object server %s returned %d", req.URL.Host, resp.StatusCode)
	}
	return res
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
