package sandboxcheck

import (
	"net/url"
	"path"
	"strings"
)

// InputURL is one Pelican/OSDF input of a job, parsed the way the Pelican
// transfer plugin reads it.
type InputURL struct {
	// Raw is the entry as it appears in the job ad.
	Raw string
	// Key identifies the object: scheme://host/path with the token prefix and
	// the query removed, stash:// written osdf:// and the host lowercased.
	// Verdicts and caches are indexed by it.
	Key string
	// Scheme is osdf, stash or pelican.
	Scheme string
	// Host is the federation host of a pelican:// URL; empty for osdf/stash,
	// whose federation is fixed.
	Host string
	// Path is the cleaned object path.
	Path string
	// TokenName is the credential the URL names ("name+osdf://..."), or empty.
	TokenName string
}

// pelicanSchemes are the schemes the Pelican plugin serves.
var pelicanSchemes = map[string]bool{"osdf": true, "stash": true, "pelican": true}

// ParseInputURL parses one input entry. ok is false for anything that is not a
// Pelican/OSDF URL (local files, http://, other plugins).
func ParseInputURL(raw string) (InputURL, bool) {
	raw = strings.TrimSpace(raw)
	idx := strings.Index(raw, "://")
	if idx <= 0 {
		return InputURL{}, false
	}
	fullScheme := strings.ToLower(raw[:idx])
	scheme := fullScheme
	tokenName := ""
	if plus := strings.LastIndex(fullScheme, "+"); plus >= 0 {
		scheme = fullScheme[plus+1:]
		tokenName = raw[:plus]
	}
	if !pelicanSchemes[scheme] {
		return InputURL{}, false
	}

	u, err := url.Parse(scheme + raw[idx:])
	if err != nil {
		return InputURL{}, false
	}
	host := u.Host
	objPath := u.Path
	if scheme != "pelican" {
		// osdf://foo/bar and osdf:///foo/bar name the same object; "foo" is a
		// path component and keeps its case.
		objPath = "/" + host + "/" + strings.TrimPrefix(objPath, "/")
		host = ""
	} else if host == "" {
		return InputURL{}, false
	}
	host = strings.ToLower(host)
	objPath = path.Clean("/" + strings.TrimPrefix(objPath, "/"))
	if objPath == "/" {
		return InputURL{}, false
	}

	keyScheme := scheme
	if scheme == "stash" {
		// Both name the OSDF federation.
		keyScheme = "osdf"
	}
	return InputURL{
		Raw:       raw,
		Key:       keyScheme + "://" + host + objPath,
		Scheme:    scheme,
		Host:      host,
		Path:      objPath,
		TokenName: tokenName,
	}, true
}

// ParseInputList extracts the Pelican/OSDF URLs from a comma-separated
// TransferInput value, deduplicated by Key in first-seen order.
func ParseInputList(list string) []InputURL {
	var out []InputURL
	seen := map[string]bool{}
	for _, item := range strings.Split(list, ",") {
		in, ok := ParseInputURL(item)
		if !ok || seen[in.Key+"|"+in.TokenName] {
			continue
		}
		seen[in.Key+"|"+in.TokenName] = true
		out = append(out, in)
	}
	return out
}
