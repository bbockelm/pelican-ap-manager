package sandboxcheck

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

// tokenProfile is the token flavor, which decides the spelling of a read scope.
type tokenProfile int

const (
	profileUnknown tokenProfile = iota
	profileWLCG
	profileSciToken
)

// tokenClaims is the part of a bearer token this package reads. The signature
// is not verified: the token's validity is the server's decision, and the
// claims are only used to predict it.
type tokenClaims struct {
	Issuer  string
	Scopes  []string
	Expiry  time.Time // zero when the token carries no exp
	Profile tokenProfile
}

// expiredBy reports whether the token is expired, or will be within slack, at now.
func (c tokenClaims) expiredBy(now time.Time, slack time.Duration) bool {
	return !c.Expiry.IsZero() && !now.Add(slack).Before(c.Expiry)
}

// tokenFromFile extracts the bearer token from a credential file the way the
// Pelican client does: a JSON document's access_token, otherwise the trimmed
// contents.
func tokenFromFile(contents []byte) string {
	s := strings.TrimSpace(string(contents))
	if strings.HasPrefix(s, "{") {
		var doc struct {
			AccessToken string `json:"access_token"`
		}
		if err := json.Unmarshal([]byte(s), &doc); err == nil {
			return strings.TrimSpace(doc.AccessToken)
		}
	}
	return s
}

// errNotJWT marks a token whose claims cannot be read.
var errNotJWT = errors.New("credential is not a readable JWT")

// parseTokenClaims decodes a JWT's payload without verifying it.
func parseTokenClaims(token string) (tokenClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return tokenClaims{}, errNotJWT
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return tokenClaims{}, errNotJWT
	}
	var raw map[string]any
	if err := json.Unmarshal(payload, &raw); err != nil {
		return tokenClaims{}, errNotJWT
	}

	var c tokenClaims
	c.Issuer, _ = raw["iss"].(string)
	switch v := raw["scope"].(type) {
	case string:
		c.Scopes = strings.Fields(v)
	case []any:
		for _, s := range v {
			if str, ok := s.(string); ok {
				c.Scopes = append(c.Scopes, strings.Fields(str)...)
			}
		}
	}
	if exp, ok := raw["exp"].(float64); ok && exp > 0 {
		c.Expiry = time.Unix(int64(exp), 0)
	}
	if _, ok := raw["wlcg.ver"]; ok {
		c.Profile = profileWLCG
	} else if ver, ok := raw["ver"].(string); ok && (strings.HasPrefix(ver, "scitoken:") || strings.HasPrefix(ver, "scitokens:")) {
		c.Profile = profileSciToken
	}
	return c, nil
}

// coverage is the outcome of matching a token against an object.
type coverage int

const (
	// coverUnknown: the claims or the namespace information do not allow a
	// decision.
	coverUnknown coverage = iota
	coverYes
	coverNo
)

// NamespaceInfo is what the director says about the namespace of an object.
type NamespaceInfo struct {
	// Namespace is the federation prefix (X-Pelican-Namespace namespace=).
	Namespace string
	// RequireToken is false for a namespace with public reads.
	RequireToken bool
	// Issuers are the token issuers the namespace accepts
	// (X-Pelican-Authorization).
	Issuers []string
	// BasePath is the issuer's scope base path (X-Pelican-Token-Generation
	// base-path), when the director sends one.
	BasePath string
}

// tokenCovers decides whether the token's issuer and read scopes cover objPath
// in the namespace. The answer is coverNo only when it is definite: the issuer
// is not one the namespace lists, or no read scope covers the object under any
// base the scopes could be relative to.
func tokenCovers(c tokenClaims, ns NamespaceInfo, objPath string) (coverage, string) {
	if len(ns.Issuers) > 0 {
		if c.Issuer == "" {
			return coverUnknown, "credential has no issuer claim"
		}
		match := false
		for _, iss := range ns.Issuers {
			if strings.TrimSuffix(iss, "/") == strings.TrimSuffix(c.Issuer, "/") {
				match = true
				break
			}
		}
		if !match {
			return coverNo, fmt.Sprintf("credential issuer %s is not accepted by namespace %s", c.Issuer, ns.Namespace)
		}
	}
	if len(c.Scopes) == 0 {
		return coverUnknown, "credential has no scope claim"
	}

	// Scopes are relative to the issuer's base path, which the director sends
	// only for the namespace's token-generation issuer. Either base may apply,
	// so the object counts as covered under either.
	var targets []string
	for _, base := range []string{ns.BasePath, ns.Namespace} {
		if base == "" {
			continue
		}
		if rel, ok := relativeTo(objPath, base); ok {
			targets = append(targets, rel)
		}
	}
	if len(targets) == 0 {
		return coverUnknown, fmt.Sprintf("object is outside namespace %s", ns.Namespace)
	}

	for _, scope := range c.Scopes {
		authz, resource, hasResource := strings.Cut(scope, ":")
		if !isReadScope(authz, c.Profile) {
			continue
		}
		for _, target := range targets {
			if !hasResource || pathCovers(resource, target) {
				return coverYes, ""
			}
		}
	}
	return coverNo, fmt.Sprintf("no read scope in the credential covers %s", targets[0])
}

func isReadScope(authz string, p tokenProfile) bool {
	switch p {
	case profileWLCG:
		return authz == "storage.read"
	case profileSciToken:
		return authz == "read"
	default:
		return authz == "storage.read" || authz == "read"
	}
}

// relativeTo returns p relative to base ("/" when equal), and whether base is a
// path-component prefix of p.
func relativeTo(p, base string) (string, bool) {
	base = path.Clean("/" + base)
	p = path.Clean("/" + p)
	if base == "/" {
		return p, true
	}
	if p == base {
		return "/", true
	}
	if strings.HasPrefix(p, base+"/") {
		return p[len(base):], true
	}
	return "", false
}

// pathCovers reports whether a scope resource covers target at path-component
// boundaries: /foo covers /foo and /foo/bar, not /foobar.
func pathCovers(resource, target string) bool {
	_, ok := relativeTo(target, resource)
	return ok
}
