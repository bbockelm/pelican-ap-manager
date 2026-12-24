package ratelimit

import (
	"fmt"
	"path"
	"strings"
)

// A source is a URL prefix selecting jobs by their input URLs (TransferInput).
//
// The OSDF has several spellings for one object: osdf:///ns/obj,
// osdf://ns/obj, stash:///ns/obj and pelican://osg-htc.org/ns/obj. A source in
// any of them, or a bare /ns path, matches job inputs in any of them. Other
// URLs match on scheme, host and path. Scheme and host compare
// case-insensitively, the path case-sensitively, and a prefix only matches at
// a path-component boundary (/ospool/ligo does not match /ospool/ligo2); '?'
// and '#' end a component, and repeated slashes and "/./" between components
// are tolerated.
//
// HTCondor picks the transfer plugin from the scheme after the last '+', '-'
// or '.' (condor_url.cpp getURLType), so a credential-scoped name+osdf://,
// name.osdf:// or name-osdf:// input is an OSDF input and matches too.
//
// URLs that PROTECTED_URL_TRANSFER_MAPFILE moves out of TransferInput (into
// TransferInputFilesFrom_*) are not seen.

// osdfDiscoveryHost is the OSDF's federation discovery host: osdf:// is
// shorthand for pelican://osg-htc.org/.
const osdfDiscoveryHost = "osg-htc.org"

// sourceForbidden are characters a source may not contain. Whitespace and
// commas separate TransferInput entries; the rest cannot be written in the
// generated regular expression without a backslash, which old ClassAd syntax
// does not treat as an escape.
const sourceForbidden = " \t\r\n,\"\\^[]"

// sourcePrefix is a parsed source.
type sourcePrefix struct {
	osdf   bool
	scheme string // lower case; unset for the OSDF
	host   string // lower case; unset for the OSDF
	path   string // cleaned, without trailing slash; "" for the root
}

// ValidateSource reports why a source cannot be used, or nil.
func ValidateSource(raw string) error {
	_, err := parseSource(raw)
	return err
}

func parseSource(raw string) (sourcePrefix, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return sourcePrefix{}, fmt.Errorf("empty source")
	}
	if i := strings.IndexAny(raw, sourceForbidden); i >= 0 {
		return sourcePrefix{}, fmt.Errorf("source %q contains %q", raw, raw[i])
	}

	scheme, rest, hasScheme := strings.Cut(raw, "://")
	if !hasScheme {
		if !strings.HasPrefix(raw, "/") {
			return sourcePrefix{}, fmt.Errorf("source %q is neither a URL nor an absolute OSDF path", raw)
		}
		return sourcePrefix{osdf: true, path: cleanSourcePath(raw)}, nil
	}
	if !validScheme(scheme) {
		return sourcePrefix{}, fmt.Errorf("source %q has an invalid scheme", raw)
	}
	scheme = strings.ToLower(scheme)
	if i := strings.LastIndexAny(scheme, "+-."); i >= 0 {
		scheme = scheme[i+1:]
		if scheme == "" {
			return sourcePrefix{}, fmt.Errorf("source %q has an invalid scheme", raw)
		}
	}
	host, p, _ := strings.Cut(rest, "/")

	switch {
	case scheme == "osdf" || scheme == "stash":
		// osdf://ns/obj puts the namespace's first component where a host
		// would be.
		return sourcePrefix{osdf: true, path: cleanSourcePath(host + "/" + p)}, nil
	case scheme == "pelican" && strings.EqualFold(host, osdfDiscoveryHost):
		return sourcePrefix{osdf: true, path: cleanSourcePath(p)}, nil
	case host == "":
		return sourcePrefix{}, fmt.Errorf("source %q has no host", raw)
	default:
		return sourcePrefix{scheme: scheme, host: strings.ToLower(host), path: cleanSourcePath(p)}, nil
	}
}

func cleanSourcePath(p string) string {
	cleaned := path.Clean("/" + p)
	if cleaned == "/" {
		return ""
	}
	return cleaned
}

func validScheme(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
		case i > 0 && (r >= '0' && r <= '9' || r == '+' || r == '-' || r == '.'):
		default:
			return false
		}
	}
	return true
}

// Pieces of the generated regular expression. None uses a backslash, which
// old ClassAd syntax does not treat as an escape.
const (
	// reEntryStart starts a TransferInput entry: the start of the list, or
	// a separator (comma or whitespace, including tab).
	reEntryStart = "(^|[[:space:],])"
	// reCredPrefix is an optional credential name before the scheme.
	reCredPrefix = "([A-Za-z0-9+.-]*[-+.])?"
	// rePathSep separates path components: one or more slashes, with "/./"
	// allowed.
	rePathSep = "/+([.]/+)*"
	// rePathEnd ends the prefix at a component boundary.
	rePathEnd = "([/?#[:space:],]|$)"
	// reOSDFHostPort is the OSDF discovery host with its optional default port.
	reOSDFHostPort = "(:443)?"
)

// regexpAlternative is the regular expression matching one TransferInput entry
// under this prefix, from the credential prefix or scheme on.
func (p sourcePrefix) regexpAlternative() string {
	if p.osdf {
		pelican := "(?i:pelican)://" + caseless(osdfDiscoveryHost) + reOSDFHostPort
		if p.path == "" {
			return reCredPrefix + "((?i:osdf|stash)://|" + pelican + "/)"
		}
		// osdf:///ns writes a slash before the namespace that osdf://ns omits.
		return reCredPrefix + "((?i:osdf|stash):///*|" + pelican + "/+)" + regexpPath(p.path) + rePathEnd
	}
	if p.path == "" {
		return reCredPrefix + caseless(p.scheme) + "://" + caseless(p.host) + rePathEnd
	}
	return reCredPrefix + caseless(p.scheme) + "://" + caseless(p.host) + "/+" + regexpPath(p.path) + rePathEnd
}

// regexpPath matches a cleaned path, without its leading slash, component by
// component.
func regexpPath(cleaned string) string {
	comps := strings.Split(strings.TrimPrefix(cleaned, "/"), "/")
	for i, c := range comps {
		comps[i] = escapeRegexp(c)
	}
	return strings.Join(comps, rePathSep)
}

// caseless wraps s, escaped, in a case-insensitive group.
func caseless(s string) string {
	return "(?i:" + escapeRegexp(s) + ")"
}

// escapeRegexp makes s match literally. Metacharacters go in a bracket
// expression rather than behind a backslash; parseSource rejects the ones a
// bracket expression cannot hold.
func escapeRegexp(s string) string {
	var b strings.Builder
	for _, r := range s {
		if strings.ContainsRune(".+*?(){}|$", r) {
			b.WriteByte('[')
			b.WriteRune(r)
			b.WriteByte(']')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// sourcesClause is the ClassAd clause matching a job with an input under any
// of the sources. A source that does not parse matches nothing, so a bad
// entry narrows the rule rather than dropping the source constraint.
func sourcesClause(sources []string) string {
	var alts []string
	for _, s := range sources {
		p, err := parseSource(s)
		if err != nil {
			continue
		}
		alts = append(alts, p.regexpAlternative())
	}
	if len(alts) == 0 {
		return "false"
	}
	pattern := reEntryStart + "(" + strings.Join(alts, "|") + ")"
	// pattern holds no '"' or '\' (parseSource rejects both), so it can be
	// quoted as-is.
	return `regexp("` + pattern + `", JOB.TransferInput ?: "")`
}
