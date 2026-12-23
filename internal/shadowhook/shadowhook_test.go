package shadowhook

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

func TestParseLocationHint(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"ip=128.104.1.1", "ip=128.104.1.1", true},
		{" ip = 2607:f388::1 ", "ip=2607:f388::1", true},
		{"lat=43.07,long=-89.4", "lat=43.07,long=-89.4", true},
		{"long=-89.4, lat=43.07", "lat=43.07,long=-89.4", true},
		{"ip=10.1.2.3", "", false},
		{"ip=192.168.0.10", "", false},
		{"ip=172.16.5.5", "", false},
		{"ip=100.64.0.1", "", false},
		{"ip=127.0.0.1", "", false},
		{"ip=169.254.1.1", "", false},
		{"ip=fe80::1", "", false},
		{"ip=fd00::1", "", false},
		{"ip=::1", "", false},
		{"ip=192.0.2.1", "", false},
		{"ip=2001:db8::1", "", false},
		{"ip=::ffff:10.0.0.1", "", false},
		{"lat=91,long=0", "", false},
		{"lat=0,long=181", "", false},
		{"lat=0", "", false},
		{"lat=0,lat=1,long=2", "", false},
		{"ip=128.104.1.1,lat=1", "", false},
		{"IP=128.104.1.1", "", false},
		{"city=madison", "", false},
		{"", "", false},
	}
	for _, c := range cases {
		got, ok := ParseLocationHint(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("ParseLocationHint(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestEPLocationHint(t *testing.T) {
	attr := MachineAttr(MachineClientLocation)
	cases := []struct {
		name       string
		ep         EPInfo
		wantHint   string
		wantSource string
	}{
		{"machine attribute wins", EPInfo{
			MachineAttrs: map[string]string{attr: "lat=1,long=2"},
			StartdIPAddr: "<128.104.1.1:9618>",
		}, "lat=1,long=2", attr},
		{"attribute name is case-insensitive", EPInfo{
			MachineAttrs: map[string]string{strings.ToLower(attr): "ip=128.104.9.9"},
		}, "ip=128.104.9.9", attr},
		{"invalid attribute falls back to the startd", EPInfo{
			MachineAttrs: map[string]string{attr: "ip=10.0.0.1"},
			StartdIPAddr: "<128.104.1.1:9618?addrs=128.104.1.1-9618&alias=ep.example.org>",
		}, "ip=128.104.1.1", LocationSourceStartd},
		{"private primary, public in addrs", EPInfo{
			StartdIPAddr: "<10.0.0.5:9618?addrs=10.0.0.5-9618+[2607:f388::5]-9618&noUDP>",
		}, "ip=2607:f388::5", LocationSourceStartd},
		{"private only (CCB) gives none", EPInfo{
			StartdIPAddr: "<192.168.1.5:9618?CCBID=128.104.100.1:9618%3fsock%3dcollector#123&addrs=192.168.1.5-9618>",
		}, "", LocationSourceNone},
		{"CGNAT gives none", EPInfo{StartdIPAddr: "<100.64.3.3:9618>"}, "", LocationSourceNone},
		{"loopback gives none", EPInfo{StartdIPAddr: "<127.0.0.1:9618>"}, "", LocationSourceNone},
		{"RemoteHost address literal", EPInfo{RemoteHost: "slot1@128.104.7.7"}, "ip=128.104.7.7", LocationSourceStartd},
		{"RemoteHost hostname is not resolved", EPInfo{RemoteHost: "slot1@ep.example.org"}, "", LocationSourceNone},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			hint, src := EPLocationHint(c.ep, []string{attr})
			if hint != c.wantHint || src != c.wantSource {
				t.Errorf("got %q from %q; want %q from %q", hint, src, c.wantHint, c.wantSource)
			}
		})
	}
}

func TestGloballyRoutable(t *testing.T) {
	for _, s := range []string{"128.104.1.1", "8.8.8.8", "2607:f388::1"} {
		if !GloballyRoutable(netip.MustParseAddr(s)) {
			t.Errorf("%s should be routable", s)
		}
	}
	for _, s := range []string{"10.0.0.1", "172.31.255.255", "192.168.1.1", "100.127.0.1", "127.0.0.1",
		"169.254.0.1", "0.1.2.3", "224.0.0.1", "255.255.255.255", "198.18.0.1", "::", "::1", "fe80::1", "fc00::1", "ff02::1"} {
		if GloballyRoutable(netip.MustParseAddr(s)) {
			t.Errorf("%s should not be routable", s)
		}
	}
}

func TestParseDigest(t *testing.T) {
	md5 := []byte("0123456789abcdef")
	sha1 := []byte("0123456789abcdefghij")
	md5b64 := base64.StdEncoding.EncodeToString(md5)
	cases := []struct {
		name   string
		values []string
		want   string
	}{
		{"crc32c hex", []string{"crc32c=0a1b2c3d"}, "crc32c:0a1b2c3d"},
		{"crc32c short hex is zero padded", []string{"crc32c=1b2c3d"}, "crc32c:001b2c3d"},
		{"crc32c XRootD base64", []string{"crc32c=ChssPQ=="}, "crc32c:0a1b2c3d"},
		{"crc32c too long is skipped", []string{"crc32c=" + fmt.Sprintf("%x", md5)}, ""},
		{"md5 base64", []string{"md5=" + md5b64}, "md5:" + md5b64},
		{"md5 hex becomes base64", []string{fmt.Sprintf("md5=%x", md5)}, "md5:" + md5b64},
		{"md5 wrong length", []string{"md5=" + base64.StdEncoding.EncodeToString(md5[:10])}, ""},
		{"sha", []string{"SHA=" + base64.StdEncoding.EncodeToString(sha1)}, "sha:" + base64.StdEncoding.EncodeToString(sha1)},
		{"adler32 ignored", []string{"adler32=01020304"}, ""},
		{"several in one value, preferred order", []string{"md5=" + md5b64 + ", crc32c=0a1b2c3d"}, "crc32c:0a1b2c3d,md5:" + md5b64},
		{"several header values", []string{"md5=" + md5b64, "crc32=ffffffff"}, "md5:" + md5b64 + ",crc32:ffffffff"},
		{"first value of an algorithm wins", []string{"crc32c=00000001", "crc32c=00000002"}, "crc32c:00000001"},
		{"garbage", []string{"crc32c", "=", "md5=!!!"}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var parts []string
			for _, v := range ParseDigest(c.values) {
				parts = append(parts, v.Alg+":"+v.Value)
			}
			if got := strings.Join(parts, ","); got != c.want {
				t.Errorf("ParseDigest(%q) = %q, want %q", c.values, got, c.want)
			}
		})
	}
	if WantDigest() != "crc32c, md5" {
		t.Errorf("WantDigest = %q", WantDigest())
	}
}

func TestChecksumEntry(t *testing.T) {
	vals := []Checksum{{"crc32c", "0a1b2c3d"}, {"md5", "MDEyMzQ1Njc4OWFiY2RlZg=="}}
	got, ok := EncodeChecksumEntry(ObjectChecksums{URL: "osdf:///ns/a.txt", Values: vals})
	if !ok || got != "osdf:///ns/a.txt=crc32c:0a1b2c3d,md5:MDEyMzQ1Njc4OWFiY2RlZg==" {
		t.Errorf("entry = %q, %v", got, ok)
	}
	for _, u := range []string{"osdf:///ns/a;b", "osdf:///ns/a b", ""} {
		if _, ok := EncodeChecksumEntry(ObjectChecksums{URL: u, Values: vals}); ok {
			t.Errorf("URL %q should not be encodable", u)
		}
	}
	if _, ok := EncodeChecksumEntry(ObjectChecksums{URL: "osdf:///ns/a"}); ok {
		t.Error("an entry without values should not be encodable")
	}
}

func TestPins(t *testing.T) {
	sum := sha256.Sum256([]byte("spki"))
	pin := PinPrefix + base64.StdEncoding.EncodeToString(sum[:])
	if SPKIPin([]byte("spki")) != pin {
		t.Fatalf("SPKIPin = %q", SPKIPin([]byte("spki")))
	}
	entries, err := ParsePins(fmt.Sprintf("Cache.Example.org:8443=%s; other.example.org:443=%s,%s", pin, pin, pin))
	if err != nil || len(entries) != 2 || entries[0].HostPort != "cache.example.org:8443" || len(entries[1].Pins) != 2 {
		t.Fatalf("ParsePins = %+v, %v", entries, err)
	}
	for _, bad := range []string{"cache.example.org=" + pin, "cache:8443=sha256/AAAA", "cache:8443=" + pin + "; bogus", "cache:8443=md5/" + pin[7:]} {
		if _, err := ParsePins(bad); err == nil {
			t.Errorf("ParsePins(%q) accepted", bad)
		}
	}
	if e, ok := EncodePinEntry(CachePins{HostPort: "c:8443", Pins: []string{pin}}); !ok || e != "c:8443="+pin {
		t.Errorf("EncodePinEntry = %q, %v", e, ok)
	}
	if _, ok := EncodePinEntry(CachePins{HostPort: "c:8443", Pins: []string{"sha256/short"}}); ok {
		t.Error("a malformed pin was encoded")
	}
}

func TestCacheURLs(t *testing.T) {
	got := ParseCacheList("https://A.example.org:8443/path, http://b.example.org +  https://c.example.org https://a.example.org:8443")
	if strings.Join(got, " ") != "https://a.example.org:8443 https://c.example.org" {
		t.Errorf("ParseCacheList = %v", got)
	}
	if hp := CacheHostPort("https://c.example.org"); hp != "c.example.org:443" {
		t.Errorf("CacheHostPort = %q", hp)
	}
	if v, err := EncodeCaches([]string{"https://a:8443", "https://b:8443"}, true); err != nil || v != "https://a:8443, https://b:8443, +" {
		t.Errorf("EncodeCaches = %q, %v", v, err)
	}
}

func TestProvableMismatch(t *testing.T) {
	origin := []Checksum{{"crc32c", "00000001"}, {"md5", "AAAA"}}
	bad := []Checksum{{"crc32c", "00000002"}}
	good := []Checksum{{"crc32c", "00000001"}}
	other := []Checksum{{"sha", "x"}}
	routes := []string{"https://a", "https://b"}
	cases := []struct {
		name     string
		origin   []Checksum
		routes   []string
		fallback bool
		observed map[string][]Checksum
		want     bool
	}{
		{"every closed route mismatches", origin, routes, false, map[string][]Checksum{"https://a": bad, "https://b": bad}, true},
		{"director fallback", origin, routes, true, map[string][]Checksum{"https://a": bad, "https://b": bad}, false},
		{"one route unobserved", origin, routes, false, map[string][]Checksum{"https://a": bad}, false},
		{"one route matches", origin, routes, false, map[string][]Checksum{"https://a": bad, "https://b": good}, false},
		{"no common algorithm", origin, routes, false, map[string][]Checksum{"https://a": bad, "https://b": other}, false},
		{"no origin checksum", nil, routes, false, map[string][]Checksum{"https://a": bad, "https://b": bad}, false},
		{"no routes", origin, nil, false, nil, false},
	}
	for _, c := range cases {
		if got := ProvableMismatch(c.origin, c.routes, c.fallback, c.observed); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestBuildAdCaps(t *testing.T) {
	var sums []ObjectChecksums
	for i := 0; i < 400; i++ {
		sums = append(sums, ObjectChecksums{URL: fmt.Sprintf("osdf:///namespace/some/longer/path/object-%04d.dat", i),
			Values: []Checksum{{"crc32c", "0a1b2c3d"}, {"md5", "MDEyMzQ1Njc4OWFiY2RlZg=="}}})
	}
	sums = append(sums, ObjectChecksums{URL: "osdf:///ns/semi;colon", Values: []Checksum{{"crc32c", "00000000"}}})
	pin := SPKIPin([]byte("k"))
	r := Response{
		Status:           StatusOK,
		Caches:           []string{"https://a.example.org:8443", "https://b.example.org:8443"},
		DirectorFallback: true,
		CachesChosen:     2,
		Pins:             []CachePins{{HostPort: "a.example.org:8443", Pins: []string{pin, pin}}},
		Checksums:        sums,
		Prestage:         PrestagePartial,
	}
	ad, res := BuildAd(r)
	val, ok := ad.EvaluateAttrString(AttrExpectedChecksums)
	if !ok || len(val) > AttrCap {
		t.Fatalf("checksums attribute missing or over the cap (%d bytes)", len(val))
	}
	entries := strings.Split(val, "; ")
	if res.ChecksumsDropped == 0 || len(entries)+res.ChecksumsDropped != len(sums) {
		t.Errorf("%d entries + %d dropped != %d", len(entries), res.ChecksumsDropped, len(sums))
	}
	for _, e := range entries {
		if !strings.HasSuffix(e, "=crc32c:0a1b2c3d,md5:MDEyMzQ1Njc4OWFiY2RlZg==") {
			t.Fatalf("entry cut mid-syntax: %q", e)
		}
	}
	if n, _ := ad.EvaluateAttrInt(AttrHookChecksumsDropped); int(n) != res.ChecksumsDropped {
		t.Errorf("%s = %d, want %d", AttrHookChecksumsDropped, n, res.ChecksumsDropped)
	}
	if v, _ := ad.EvaluateAttrString(AttrPreferredCaches); v != "https://a.example.org:8443, https://b.example.org:8443, +" {
		t.Errorf("caches = %q", v)
	}
	if v, _ := ad.EvaluateAttrString(AttrCachePins); v != "a.example.org:8443="+pin+","+pin {
		t.Errorf("pins = %q", v)
	}
	if _, ok := ad.Lookup(AttrHookStatusCode); ok {
		t.Error("an ok response set HookStatusCode")
	}

	// The total cap: pins fill their attribute, checksums get the rest.
	var pins []CachePins
	for i := 0; i < 200; i++ {
		pins = append(pins, CachePins{HostPort: fmt.Sprintf("cache-%03d.example.org:8443", i), Pins: []string{pin, pin}})
	}
	r.Pins = pins
	ad, res = BuildAd(r)
	pv, _ := ad.EvaluateAttrString(AttrCachePins)
	cv, _ := ad.EvaluateAttrString(AttrExpectedChecksums)
	kv, _ := ad.EvaluateAttrString(AttrPreferredCaches)
	if res.PinsDropped == 0 || len(pv)+len(cv)+len(kv) > TotalCap {
		t.Errorf("pins dropped %d; total %d bytes", res.PinsDropped, len(pv)+len(cv)+len(kv))
	}
	if _, err := ParsePins(pv); err != nil {
		t.Errorf("capped pins do not parse: %v", err)
	}

	// The rendered ad parses back.
	if _, err := classad.ParseOld(ad.MarshalOld()); err != nil {
		t.Errorf("rendered ad does not parse: %v", err)
	}
}

func TestBuildAdFailure(t *testing.T) {
	ad, _ := BuildAd(Response{Status: StatusFailed, Message: "pelican-man: proven"})
	if code, ok := ad.EvaluateAttrInt(AttrHookStatusCode); !ok || code != FailureStatusCode {
		t.Errorf("HookStatusCode = %d, %v", code, ok)
	}
	if msg, _ := ad.EvaluateAttrString(AttrHookStatusMessage); msg != "pelican-man: proven" {
		t.Errorf("HookStatusMessage = %q", msg)
	}
	for _, status := range []string{StatusOK, StatusPartial, StatusUnavailable, StatusError, StatusDenied, StatusUnknownJob} {
		ad, _ := BuildAd(Response{Status: status})
		if _, ok := ad.Lookup(AttrHookStatusCode); ok {
			t.Errorf("status %s set HookStatusCode", status)
		}
		if _, ok := ad.Lookup(AttrPreferredCaches); ok {
			t.Errorf("status %s set caches", status)
		}
	}
}

func TestRequestFromJobAd(t *testing.T) {
	ad, err := classad.ParseOld(`ClusterId = 12
ProcId = 3
MachineAttrPelicanClientLocation0 = "lat=1,long=2"
MachineAttrGLIDEIN_Site0 = "X"
MachineAttrCpus0 = 4
StartdIpAddr = "<128.104.1.1:9618>"
RemoteHost = "slot1@ep"
TransferInput = "osdf:///ns/a"
`)
	if err != nil {
		t.Fatal(err)
	}
	req, err := RequestFromJobAd(ad)
	if err != nil {
		t.Fatal(err)
	}
	if req.Cluster != 12 || req.Proc != 3 || req.EP.StartdIPAddr != "<128.104.1.1:9618>" || req.EP.RemoteHost != "slot1@ep" {
		t.Errorf("request = %+v", req)
	}
	if v, ok := MachineAttrValue(req.EP, MachineClientLocation); !ok || v != "lat=1,long=2" {
		t.Errorf("location attr = %q, %v", v, ok)
	}
	if len(req.EP.MachineAttrs) != 2 {
		t.Errorf("machine attrs = %v (non-strings are skipped)", req.EP.MachineAttrs)
	}
	if _, err := RequestFromJobAd(classad.New()); err == nil {
		t.Error("an ad without a job id was accepted")
	}
}
