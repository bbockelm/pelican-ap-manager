package shadowhook

import (
	"math"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// Machine attributes an execution point can advertise. Listed in
// SYSTEM_JOB_MACHINE_ATTRS, the schedd copies them into the job ad as
// MachineAttr<Name>0.
const (
	// MachineClientLocation is the EP's location in X-Pelican-Client-Location
	// syntax: "ip=<address>" or "lat=<degrees>,long=<degrees>".
	MachineClientLocation = "PelicanClientLocation"
	// MachineLocalCaches lists caches local to the EP (https URLs, comma or
	// whitespace separated).
	MachineLocalCaches = "PelicanLocalCaches"
	// MachineLocalCachePins are pins for those caches, in PelicanCachePins
	// syntax.
	MachineLocalCachePins = "PelicanLocalCachePins"
)

// MachineAttr is the job-ad name the schedd gives machine attribute name.
func MachineAttr(name string) string { return "MachineAttr" + name + "0" }

// LocationSourceStartd and LocationSourceNone are Response.LocationSource
// values other than a machine attribute name.
const (
	LocationSourceStartd = "startd-address"
	LocationSourceNone   = "none"
)

// ParseLocationHint validates an X-Pelican-Client-Location value and returns
// it normalized: "ip=<address>" with a globally routable address, or
// "lat=<degrees>,long=<degrees>" within range. Keys are lowercase and appear
// once, as the director requires.
func ParseLocationHint(raw string) (string, bool) {
	fields := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return "", false
		}
		if k != "ip" && k != "lat" && k != "long" {
			return "", false
		}
		if _, dup := fields[k]; dup {
			return "", false
		}
		fields[k] = v
	}
	if ip, ok := fields["ip"]; ok {
		if len(fields) != 1 {
			return "", false
		}
		addr, err := netip.ParseAddr(ip)
		if err != nil || addr.Zone() != "" || !GloballyRoutable(addr) {
			return "", false
		}
		return "ip=" + addr.Unmap().String(), true
	}
	latS, okLat := fields["lat"]
	longS, okLong := fields["long"]
	if !okLat || !okLong || len(fields) != 2 {
		return "", false
	}
	lat, err1 := strconv.ParseFloat(latS, 64)
	long, err2 := strconv.ParseFloat(longS, 64)
	if err1 != nil || err2 != nil || math.IsNaN(lat) || math.IsNaN(long) ||
		lat < -90 || lat > 90 || long < -180 || long > 180 {
		return "", false
	}
	return "lat=" + strconv.FormatFloat(lat, 'g', -1, 64) + ",long=" + strconv.FormatFloat(long, 'g', -1, 64), true
}

// nonGlobal are ranges IsGlobalUnicast and IsPrivate leave in that a GeoIP
// lookup cannot place: this-network, shared address space (CGNAT), IETF
// protocol assignments, documentation, benchmarking, reserved, and IPv6
// documentation/discard/special ranges.
var nonGlobal = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
}

// GloballyRoutable reports whether addr is a public unicast address: not
// loopback, link-local, private (RFC 1918, ULA), CGNAT, multicast,
// unspecified, or a documentation, benchmarking or reserved range.
func GloballyRoutable(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || !addr.IsGlobalUnicast() || addr.IsPrivate() || addr.IsLoopback() ||
		addr.IsLinkLocalUnicast() || addr.IsMulticast() || addr.IsUnspecified() {
		return false
	}
	for _, p := range nonGlobal {
		if p.Contains(addr) {
			return false
		}
	}
	return true
}

// SinfulAddrs returns the address literals in a sinful string,
// "<host:port?addrs=a-port+[b]-port&...>": the primary host, then each entry
// of addrs. Hostnames are skipped.
func SinfulAddrs(sinful string) []netip.Addr {
	s := strings.TrimSpace(sinful)
	s = strings.TrimPrefix(s, "<")
	s = strings.TrimSuffix(s, ">")
	hostPort, query, _ := strings.Cut(s, "?")
	var out []netip.Addr
	if ap, err := netip.ParseAddrPort(hostPort); err == nil {
		out = append(out, ap.Addr())
	} else if a, err := netip.ParseAddr(strings.Trim(hostPort, "[]")); err == nil {
		out = append(out, a)
	}
	for _, kv := range strings.Split(query, "&") {
		k, v, _ := strings.Cut(kv, "=")
		if k != "addrs" {
			continue
		}
		if unesc, err := url.QueryUnescape(v); err == nil && !strings.Contains(v, "+") {
			v = unesc
		}
		for _, entry := range strings.Split(v, "+") {
			// "1.2.3.4-9618" or "[2001:db8::1]-9618"
			if i := strings.LastIndex(entry, "-"); i > 0 {
				entry = entry[:i]
			}
			if a, err := netip.ParseAddr(strings.Trim(entry, "[]")); err == nil {
				out = append(out, a)
			}
		}
	}
	return out
}

// EPLocationHint chooses the location the director should sort caches for:
// the first of attrs (job-ad attribute names) whose value in ep is a valid
// hint, else the first globally routable address of the startd (StartdIpAddr,
// then an address literal in RemoteHost), else none. source names where the
// hint came from.
func EPLocationHint(ep EPInfo, attrs []string) (hint, source string) {
	for _, a := range attrs {
		v, ok := lookupFold(ep.MachineAttrs, a)
		if !ok {
			continue
		}
		if h, ok := ParseLocationHint(v); ok {
			return h, a
		}
	}
	for _, addr := range SinfulAddrs(ep.StartdIPAddr) {
		if GloballyRoutable(addr) {
			return "ip=" + addr.Unmap().String(), LocationSourceStartd
		}
	}
	if _, host, ok := strings.Cut(ep.RemoteHost, "@"); ok {
		if a, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil && GloballyRoutable(a) {
			return "ip=" + a.Unmap().String(), LocationSourceStartd
		}
	}
	return "", LocationSourceNone
}

// MachineAttrValue returns machine attribute name's value (its
// MachineAttr<name>0 form) in ep.
func MachineAttrValue(ep EPInfo, name string) (string, bool) {
	return lookupFold(ep.MachineAttrs, MachineAttr(name))
}

// lookupFold finds a ClassAd attribute name case-insensitively.
func lookupFold(m map[string]string, name string) (string, bool) {
	if v, ok := m[name]; ok {
		return v, true
	}
	for k, v := range m {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return "", false
}
