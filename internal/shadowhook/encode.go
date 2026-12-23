package shadowhook

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

// Job-ad attributes the hook writes. The first three are read by the Pelican
// plugin; the PelicanHook* attributes are diagnostics.
const (
	AttrPreferredCaches   = "PelicanPreferredCaches"
	AttrCachePins         = "PelicanCachePins"
	AttrExpectedChecksums = "PelicanExpectedChecksums"

	AttrHookStatus           = "PelicanHookStatus"
	AttrHookMessage          = "PelicanHookMessage"
	AttrHookSandbox          = "PelicanHookSandbox"
	AttrHookLocationSource   = "PelicanHookLocationSource"
	AttrHookCachesChosen     = "PelicanHookCachesChosen"
	AttrHookPrestage         = "PelicanHookPrestage"
	AttrHookChecksumsDropped = "PelicanHookChecksumsDropped"
	AttrHookPinsDropped      = "PelicanHookPinsDropped"
	AttrHookCacheMismatches  = "PelicanHookCacheMismatches"

	// AttrHookStatusCode and AttrHookStatusMessage are the shadow's: a
	// non-zero code fails the job start.
	AttrHookStatusCode    = "HookStatusCode"
	AttrHookStatusMessage = "HookStatusMessage"
)

// WantDigests are the checksum algorithms asked for with Want-Digest: crc32c
// (the native origin's default) and md5 (multiuser XRootD and blob origins).
var WantDigests = []string{"crc32c", "md5"}

// WantDigest is the Want-Digest request header value.
func WantDigest() string { return strings.Join(WantDigests, ", ") }

// digestOrder is the order checksums are reported in; these are the
// algorithms the Pelican plugin knows, with their decoded sizes.
var digestOrder = []string{"crc32c", "md5", "crc32", "sha"}

var digestSizes = map[string]int{"crc32c": 4, "crc32": 4, "md5": 16, "sha": 20}

// ParseDigest reads RFC 3230 Digest header values into checksums in the
// encoding the Pelican plugin reads: crc32c and crc32 as 8 lowercase hex
// digits, md5 and sha (SHA-1) as standard base64. crc32c/crc32 are accepted
// as hex, or as the 8-character base64 XRootD sends; md5/sha as base64, or
// hex. Unknown algorithms (adler32 among them) and values of the wrong size
// are skipped.
func ParseDigest(values []string) []Checksum {
	got := map[string]string{}
	for _, line := range values {
		for _, entry := range strings.Split(line, ",") {
			alg, val, ok := strings.Cut(strings.TrimSpace(entry), "=")
			if !ok {
				continue
			}
			alg = strings.ToLower(strings.TrimSpace(alg))
			if _, known := digestSizes[alg]; !known {
				continue
			}
			if _, dup := got[alg]; dup {
				continue
			}
			if v, ok := normalizeDigest(alg, strings.TrimSpace(val)); ok {
				got[alg] = v
			}
		}
	}
	var out []Checksum
	for _, alg := range digestOrder {
		if v, ok := got[alg]; ok {
			out = append(out, Checksum{Alg: alg, Value: v})
		}
	}
	return out
}

func normalizeDigest(alg, val string) (string, bool) {
	size := digestSizes[alg]
	if size == 4 {
		if len(val) == 8 && strings.HasSuffix(val, "==") {
			if b, err := base64.StdEncoding.DecodeString(val); err == nil && len(b) == 4 {
				return hex.EncodeToString(b), true
			}
		}
		if len(val) == 0 || len(val) > 8 {
			return "", false
		}
		n, err := strconv.ParseUint(val, 16, 32)
		if err != nil {
			return "", false
		}
		return fmt.Sprintf("%08x", n), true
	}
	if b, err := base64.StdEncoding.DecodeString(val); err == nil && len(b) == size {
		return base64.StdEncoding.EncodeToString(b), true
	}
	if len(val) == 2*size {
		if b, err := hex.DecodeString(val); err == nil {
			return base64.StdEncoding.EncodeToString(b), true
		}
	}
	return "", false
}

// EncodeChecksumEntry renders one PelicanExpectedChecksums entry,
// "<url>=<alg>:<value>[,<alg>:<value>]", keyed by the input as written in
// TransferInput. ok is false for a URL the syntax cannot carry (one holding
// ';', ',' or whitespace) or no values.
func EncodeChecksumEntry(c ObjectChecksums) (string, bool) {
	if c.URL == "" || len(c.Values) == 0 || strings.ContainsAny(c.URL, ";,") || strings.IndexFunc(c.URL, unicode.IsSpace) >= 0 {
		return "", false
	}
	parts := make([]string, len(c.Values))
	for i, v := range c.Values {
		parts[i] = v.Alg + ":" + v.Value
	}
	return c.URL + "=" + strings.Join(parts, ","), true
}

// PinPrefix starts a pin's text form.
const PinPrefix = "sha256/"

// SPKIPin returns the pin of a DER-encoded SubjectPublicKeyInfo:
// "sha256/" + base64(SHA-256(spki)).
func SPKIPin(spki []byte) string {
	sum := sha256.Sum256(spki)
	return PinPrefix + base64.StdEncoding.EncodeToString(sum[:])
}

// validPin reports whether s is "sha256/" + base64 of 32 bytes.
func validPin(s string) bool {
	b64, ok := strings.CutPrefix(s, PinPrefix)
	if !ok {
		return false
	}
	b, err := base64.StdEncoding.DecodeString(b64)
	return err == nil && len(b) == sha256.Size
}

// EncodePinEntry renders one PelicanCachePins entry,
// "<host>:<port>=sha256/<base64>[,sha256/<base64>]".
func EncodePinEntry(p CachePins) (string, bool) {
	if !validHostPort(p.HostPort) || len(p.Pins) == 0 {
		return "", false
	}
	for _, pin := range p.Pins {
		if !validPin(pin) {
			return "", false
		}
	}
	return p.HostPort + "=" + strings.Join(p.Pins, ","), true
}

// ParsePins parses PelicanCachePins syntax: entries separated by ";", each
// "<host>:<port>=<pin>[,<pin>]". Any malformed entry is an error, as it is for
// the plugin.
func ParsePins(s string) ([]CachePins, error) {
	var out []CachePins
	for _, entry := range strings.Split(s, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		hp, pins, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("pin entry %q has no '='", entry)
		}
		hp = strings.ToLower(strings.TrimSpace(hp))
		if !validHostPort(hp) {
			return nil, fmt.Errorf("pin entry %q does not name host:port with a port in 1-65535", entry)
		}
		cp := CachePins{HostPort: hp}
		for _, pin := range strings.Split(pins, ",") {
			pin = strings.TrimSpace(pin)
			if !validPin(pin) {
				return nil, fmt.Errorf("pin entry %q has a malformed pin", entry)
			}
			cp.Pins = append(cp.Pins, pin)
		}
		out = append(out, cp)
	}
	return out, nil
}

// ParseCacheList reads a cache list (comma or whitespace separated) into
// normalized https cache URLs; other entries, including "+", are dropped.
func ParseCacheList(s string) []string {
	var out []string
	seen := map[string]bool{}
	for _, f := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
		if c, ok := CacheBase(f); ok && !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	return out
}

// CacheBase reduces a cache URL to "https://host[:port]", lowercase; ok is
// false for anything but an https URL with a host.
func CacheBase(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Hostname() == "" || u.User != nil {
		return "", false
	}
	if p := u.Port(); p != "" && !validPort(p) {
		return "", false
	}
	return "https://" + strings.ToLower(u.Host), true
}

// validHostPort reports whether s is host:port with a host and a port in
// 1-65535.
func validHostPort(s string) bool {
	host, port, err := net.SplitHostPort(s)
	return err == nil && host != "" && validPort(port)
}

// validPort reports whether p is a decimal port in 1-65535.
func validPort(p string) bool {
	n, err := strconv.Atoi(p)
	return err == nil && n >= 1 && n <= 65535 && p == strconv.Itoa(n)
}

// CacheHostPort is the host:port a cache URL connects to (port 443 when
// none is given), the key of its pins.
func CacheHostPort(cacheURL string) string {
	u, err := url.Parse(cacheURL)
	if err != nil || u.Host == "" {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if port == "" {
		port = "443"
	}
	if host == "" || !validPort(port) {
		return ""
	}
	return net.JoinHostPort(host, port)
}

// ErrNoCaches is returned by EncodeCaches for an empty list.
var ErrNoCaches = errors.New("no caches")

// EncodeCaches renders PelicanPreferredCaches: the caches separated by ", ",
// ending in "+" when the plugin may fall back to the director.
func EncodeCaches(caches []string, fallback bool) (string, error) {
	if len(caches) == 0 {
		return "", ErrNoCaches
	}
	out := strings.Join(caches, ", ")
	if fallback {
		out += ", +"
	}
	return out, nil
}
