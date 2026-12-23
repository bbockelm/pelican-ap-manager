package sandboxcheck

import (
	"context"
	"errors"
	"net/url"
	"sort"
	"strings"
	"time"
)

// This file exposes the prober's federation access to other callers (the
// shadow-hook API) without involving the Checker's caches or verdicts.

// ErrNoOrigin is returned by LocateOrigins when the director named no usable
// origin for the object (not found, no direct-read origin, or a non-https
// origin).
var ErrNoOrigin = errors.New("the director named no usable origin")

// OriginLocations are the origins the director sends a direct read of an
// object to.
type OriginLocations struct {
	// URLs are the https origin URLs for the object, the redirect target
	// first.
	URLs []string
	// Complete is set when URLs is every origin the director knows for the
	// namespace.
	Complete bool
	// Namespace is what the director said about the object's namespace.
	Namespace NamespaceInfo
}

// Allowed returns why the input's federation may not be contacted, or nil.
func (p *Prober) Allowed(in InputURL) error {
	if _, why := p.federationRoot(in); why != "" {
		return errors.New(why)
	}
	return nil
}

// DirectorEndpoint returns the director of the input's federation, from its
// discovery document (cached for DiscoveryTTL).
func (p *Prober) DirectorEndpoint(ctx context.Context, in InputURL) (string, error) {
	root, why := p.federationRoot(in)
	if why != "" {
		return "", errors.New(why)
	}
	return p.directorFor(ctx, root, time.Now())
}

// FederationKey identifies the input's federation: the normalized discovery
// host, or "" when it may not be contacted.
func (p *Prober) FederationKey(in InputURL) string {
	root, why := p.federationRoot(in)
	if why != "" {
		return ""
	}
	return NormalizeFederationHost(root)
}

// LocateOrigins asks the director which origins serve direct reads of the
// object, without a credential and without following the redirect.
func (p *Prober) LocateOrigins(ctx context.Context, in InputURL) (OriginLocations, error) {
	res := p.lookup(ctx, in, time.Now())
	switch res.outcome {
	case outcomeRedirect:
		return OriginLocations{URLs: res.origins, Complete: res.complete, Namespace: res.namespace}, nil
	case outcomeTransient:
		return OriginLocations{}, errors.New(res.detail)
	default:
		return OriginLocations{}, ErrNoOrigin
	}
}

// LinkTargets orders a director's redirect target and Link header (RFC 6249
// duplicates, by pri) into a list of https URLs, the target first. complete
// is set when the Link header names the target and fewer servers than the
// director's limit, all https.
func LinkTargets(target *url.URL, links []string) (urls []string, complete bool) {
	return originList(target, links)
}

// ParseNamespace reads the director's X-Pelican-Namespace,
// X-Pelican-Authorization and X-Pelican-Token-Generation headers.
func ParseNamespace(h map[string][]string) (NamespaceInfo, bool) {
	return parseNamespaceHeaders(h)
}

// ChooseToken returns the bearer token the Pelican plugin would present for
// objPath in ns from the job's credentials: one whose claims cover the
// object and that is not expired at now, preferring the credential the URL
// names (tokenName), then scitokens, then by service name. It returns ""
// when no credential is known to cover the object.
func ChooseToken(creds []Credential, tokenName string, ns NamespaceInfo, objPath string, now time.Time) string {
	named := func(c Credential) bool {
		return tokenName != "" && (c.Service == tokenName ||
			c.Service == strings.ReplaceAll(tokenName, ".", "_") ||
			c.Service == strings.ReplaceAll(tokenName, "*", "_"))
	}
	cands := append([]Credential(nil), creds...)
	sort.SliceStable(cands, func(a, b int) bool {
		if named(cands[a]) != named(cands[b]) {
			return named(cands[a])
		}
		if (cands[a].Service == "scitokens") != (cands[b].Service == "scitokens") {
			return cands[a].Service == "scitokens"
		}
		return cands[a].Service < cands[b].Service
	})
	for _, c := range cands {
		claims, err := parseTokenClaims(c.Token)
		if err != nil || claims.expiredBy(now, expirySlack) {
			continue
		}
		if cov, _ := tokenCovers(claims, ns, objPath); cov == coverYes {
			return c.Token
		}
	}
	return ""
}
