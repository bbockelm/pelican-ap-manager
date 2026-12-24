package hookapi

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

func TestPrepareChoosesCachesPinsChecksumsAndPrestages(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	job := testJob("osdf:///test/a.txt, local.txt, osdf:///test/dir/, osdf:///test/p.tar?pack=auto, osdf:///test/r?recursive, osdf:///test/a.txt")
	resp := p.Prepare(context.Background(), job, locationEP("lat=43.07,long=-89.4"))

	if resp.Status != shadowhook.StatusOK {
		t.Fatalf("status %s (%s)", resp.Status, resp.Message)
	}
	want := []string{f.cacheURL(0), f.cacheURL(1)}
	if strings.Join(resp.Caches, " ") != strings.Join(want, " ") || !resp.DirectorFallback || resp.CachesChosen != 2 {
		t.Errorf("caches %v fallback %v chosen %d; want %v (pri order)", resp.Caches, resp.DirectorFallback, resp.CachesChosen, want)
	}
	if f.hints[0] != "lat=43.07,long=-89.4" {
		t.Errorf("director got location %q", f.hints[0])
	}
	if len(resp.Pins) != 2 {
		t.Fatalf("pins = %+v", resp.Pins)
	}
	for i, pins := range resp.Pins {
		if pins.HostPort != shadowhook.CacheHostPort(want[i]) || pins.Pins[0] != shadowhook.SPKIPin(f.caches[i].Certificate().RawSubjectPublicKeyInfo) {
			t.Errorf("pins[%d] = %+v", i, pins)
		}
	}
	if len(resp.Checksums) != 1 || resp.Checksums[0].URL != "osdf:///test/a.txt" ||
		resp.Checksums[0].Values[0] != (shadowhook.Checksum{Alg: "crc32c", Value: "0a1b2c3d"}) {
		t.Errorf("checksums = %+v (only the single object a.txt)", resp.Checksums)
	}
	if resp.Prestage != shadowhook.PrestageDone || resp.PrestageStarted != 2 || resp.PrestageCompleted != 2 || f.prestages.Load() != 2 {
		t.Errorf("prestage %s started %d completed %d; cache saw %d", resp.Prestage, resp.PrestageStarted, resp.PrestageCompleted, f.prestages.Load())
	}
	if resp.LocationSource != shadowhook.MachineAttr(shadowhook.MachineClientLocation) {
		t.Errorf("location source %q", resp.LocationSource)
	}

	// A second job reuses the cached director order, pins and checksum.
	before := f.requests.Load()
	resp = p.Prepare(context.Background(), job, locationEP("lat=43.07,long=-89.4"))
	if f.requests.Load() != before || len(resp.Checksums) != 1 || len(resp.Pins) != 2 {
		t.Errorf("second request made %d federation requests; checksums %d pins %d", f.requests.Load()-before, len(resp.Checksums), len(resp.Pins))
	}
	st := p.Stats()
	if st.ChecksumsObtained != 1 || st.PinsCaptured != 2 || st.CachesChosen != 4 || st.PrestagesStarted != 4 {
		t.Errorf("stats = %+v", st)
	}
}

func TestPrepareWithoutLocationChoosesNoCaches(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	ep := shadowhook.EPInfo{StartdIPAddr: "<10.1.2.3:9618?addrs=10.1.2.3-9618>"}
	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), ep)
	if len(resp.Caches) != 0 || resp.Prestage != shadowhook.PrestageSkipped || resp.LocationSource != shadowhook.LocationSourceNone {
		t.Errorf("caches %v prestage %s source %s", resp.Caches, resp.Prestage, resp.LocationSource)
	}
	if f.directorObject.Load() != 0 {
		t.Error("the director's cache endpoint was asked without a location")
	}
	if len(resp.Checksums) != 1 {
		t.Errorf("checksums = %+v", resp.Checksums)
	}
}

func TestPrepareIgnoresOrderNotSortedForHint(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.honorHint = false })
	p := f.preparer(t, testConfig())
	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), locationEP("ip=128.104.1.1"))
	if len(resp.Caches) != 0 || p.Stats().HintNotHonored != 1 {
		t.Errorf("caches %v from a director that did not sort for the hint", resp.Caches)
	}
}

func TestHintAppliedHeaderReplacesDebugOutput(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	job := testJob("osdf:///test/a.txt")
	resp := p.Prepare(context.Background(), job, locationEP("ip=128.104.1.1"))
	if len(resp.Caches) != 2 {
		t.Fatalf("caches %v from a director that sent the applied header", resp.Caches)
	}
	// A new hint is a new director request; the director is known to send
	// the header, so no debug output is asked for.
	resp = p.Prepare(context.Background(), job, locationEP("ip=128.104.1.2"))
	if len(resp.Caches) != 2 || f.directorObject.Load() != 2 {
		t.Fatalf("caches %v after %d director lookups", resp.Caches, f.directorObject.Load())
	}
	if n := f.debugRequests.Load(); n != 1 {
		t.Errorf("debug output requested %d times; want only before the header was seen", n)
	}
	// Without the header, a debug body is not consulted.
	f.set(func(f *fakeFed) { f.appliedHeader = false })
	resp = p.Prepare(context.Background(), job, locationEP("ip=128.104.1.3"))
	if len(resp.Caches) != 0 || p.Stats().HintNotHonored != 1 || f.debugRequests.Load() != 1 {
		t.Errorf("caches %v, not honored %d, debug requests %d", resp.Caches, p.Stats().HintNotHonored, f.debugRequests.Load())
	}
}

func TestHintDebugFallbackWithoutAppliedHeader(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.appliedHeader = false })
	p := f.preparer(t, testConfig())
	job := testJob("osdf:///test/a.txt")
	for i, hint := range []string{"ip=128.104.1.1", "ip=128.104.1.2"} {
		resp := p.Prepare(context.Background(), job, locationEP(hint))
		if len(resp.Caches) != 2 {
			t.Fatalf("hint %s: caches %v from the debug body", hint, resp.Caches)
		}
		if n := f.debugRequests.Load(); n != int64(i+1) {
			t.Errorf("hint %s: debug output requested %d times", hint, n)
		}
	}
}

func TestPrepareLocalCaches(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	pin := shadowhook.SPKIPin([]byte("local"))
	ep := locationEP("ip=128.104.1.1")
	ep.MachineAttrs[shadowhook.MachineAttr(shadowhook.MachineLocalCaches)] = "https://local.invalid:8443, " + f.caches[1].URL
	ep.MachineAttrs[shadowhook.MachineAttr(shadowhook.MachineLocalCachePins)] = "local.invalid:8443=" + pin

	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), ep)
	want := []string{"https://local.invalid:8443", f.cacheURL(1), f.cacheURL(0)}
	if strings.Join(resp.Caches, " ") != strings.Join(want, " ") {
		t.Fatalf("caches %v, want %v", resp.Caches, want)
	}
	// The federation-listed local cache is contacted; the unknown one is not,
	// and carries the EP's pins.
	if resp.Pins[0].HostPort != "local.invalid:8443" || resp.Pins[0].Pins[0] != pin {
		t.Errorf("local pins = %+v", resp.Pins[0])
	}
	if len(resp.Pins) != 3 || resp.PrestageStarted != 2 {
		t.Errorf("pins %d, prestages %d; want 3 and 2 (no request to the unlisted cache)", len(resp.Pins), resp.PrestageStarted)
	}
	if resp.CachesChosen != 2 {
		t.Errorf("caches chosen %d", resp.CachesChosen)
	}
}

func TestStaleChecksumIsNeverEmitted(t *testing.T) {
	f := newFakeFed(t)
	cfg := testConfig()
	cfg.ChecksumTTL = time.Minute
	p := f.preparer(t, cfg)
	now := time.Now()
	p.now = func() time.Time { return now }
	job := testJob("osdf:///test/a.txt")

	if resp := p.Prepare(context.Background(), job, shadowhook.EPInfo{}); len(resp.Checksums) != 1 {
		t.Fatalf("no checksum at first: %+v", resp)
	}
	// The origin stops answering; within the TTL the observation is reused.
	f.set(func(f *fakeFed) { f.originStatus = http.StatusServiceUnavailable })
	now = now.Add(59 * time.Second)
	if resp := p.Prepare(context.Background(), job, shadowhook.EPInfo{}); len(resp.Checksums) != 1 {
		t.Errorf("checksum not reused within the TTL")
	}
	// At the TTL it is not used, and nothing replaces it.
	now = now.Add(time.Second)
	if resp := p.Prepare(context.Background(), job, shadowhook.EPInfo{}); len(resp.Checksums) != 0 {
		t.Errorf("a checksum %s old was emitted: %+v", cfg.ChecksumTTL, resp.Checksums)
	}
	// Even an entry that outlived its TTL in the cache is not used.
	key := "osdf:///test/a.txt|"
	p.cacheMu.Lock()
	p.sums[key] = sumEntry{values: []shadowhook.Checksum{{Alg: "crc32c", Value: "deadbeef"}}, at: now.Add(-2 * time.Minute), expires: now.Add(time.Hour)}
	p.cacheMu.Unlock()
	if resp := p.Prepare(context.Background(), job, shadowhook.EPInfo{}); len(resp.Checksums) != 0 {
		t.Errorf("a stale cached checksum was emitted: %+v", resp.Checksums)
	}
}

func TestOriginWithoutDigestGivesNoChecksum(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.originDigest = "adler32=01020304" })
	p := f.preparer(t, testConfig())
	if resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), shadowhook.EPInfo{}); len(resp.Checksums) != 0 {
		t.Errorf("checksums = %+v", resp.Checksums)
	}
}

func TestPrepareAnswersWithinBudget(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.directorDelay = 5 * time.Second; f.originDelay = 5 * time.Second })
	cfg := testConfig()
	cfg.Budget = time.Second
	p := f.preparer(t, cfg)
	start := time.Now()
	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt, osdf:///test/b.txt"), locationEP("ip=128.104.1.1"))
	if el := time.Since(start); el > 1500*time.Millisecond {
		t.Errorf("answered after %s with a 1s budget", el)
	}
	if resp.Status != shadowhook.StatusPartial || p.Stats().BudgetExpired != 1 {
		t.Errorf("status %s, budget expirations %d", resp.Status, p.Stats().BudgetExpired)
	}
}

func TestRateLimitBoundsRequests(t *testing.T) {
	f := newFakeFed(t)
	cfg := testConfig()
	cfg.RequestRate = 2 // burst 20
	cfg.Budget = 2 * time.Second
	p := f.preparer(t, cfg)
	var inputs []string
	for i := 0; i < 40; i++ {
		inputs = append(inputs, fmt.Sprintf("osdf:///test/obj%02d", i))
	}
	start := time.Now()
	resp := p.Prepare(context.Background(), testJob(strings.Join(inputs, ",")), shadowhook.EPInfo{})
	elapsed := time.Since(start)
	sent := f.requests.Load()
	allowed := int64(20 + 2*elapsed.Seconds() + 1)
	if sent > allowed || p.Stats().OutboundRequests != sent {
		t.Errorf("%d requests in %s (outbound counted %d); the limiter allows %d", sent, elapsed, p.Stats().OutboundRequests, allowed)
	}
	if p.Stats().RateLimited == 0 || len(resp.Checksums) == 0 || len(resp.Checksums) == len(inputs) {
		t.Errorf("rate limited %d, checksums %d of %d", p.Stats().RateLimited, len(resp.Checksums), len(inputs))
	}

	// A zero rate sends nothing.
	cfg.RequestRate = 0
	p2 := f.preparer(t, cfg)
	before := f.requests.Load()
	p2.Prepare(context.Background(), testJob("osdf:///test/zero"), locationEP("ip=128.104.1.1"))
	if f.requests.Load() != before {
		t.Errorf("rate 0 sent %d requests", f.requests.Load()-before)
	}
}

func TestCacheMismatchIsReportedNotFailed(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.cacheDigest = "crc32c=ffffffff" })
	p := f.preparer(t, testConfig())
	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), locationEP("ip=128.104.1.1"))
	if resp.CacheMismatches != 2 || f.cacheHeads.Load() != 2 {
		t.Errorf("mismatches %d after %d cache HEADs", resp.CacheMismatches, f.cacheHeads.Load())
	}
	// Every listed cache serves the wrong checksum, but the plugin can still
	// fall back to the director: nothing is proven.
	if resp.Status == shadowhook.StatusFailed || p.Stats().FailuresIssued != 0 {
		t.Errorf("status %s: the start was failed despite the director fallback", resp.Status)
	}
	ad, _ := shadowhook.BuildAd(resp)
	if _, ok := ad.Lookup(shadowhook.AttrHookStatusCode); ok {
		t.Error("HookStatusCode set")
	}
}

func TestHandshakePinsLeafAndIssuer(t *testing.T) {
	root, rootKey := makeCert(t, "root", nil, nil, true)
	inter, interKey := makeCert(t, "intermediate", root, rootKey, true)
	leaf, leafKey := makeCert(t, "leaf", inter, interKey, false)
	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.Raw, inter.Raw}, PrivateKey: leafKey}}}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	pool := x509.NewCertPool()
	pool.AddCert(root)
	p.setRootCAs(pool)
	hp := strings.TrimPrefix(srv.URL, "https://")
	pins := p.cachePins(context.Background(), hp)
	want := []string{shadowhook.SPKIPin(leaf.RawSubjectPublicKeyInfo), shadowhook.SPKIPin(inter.RawSubjectPublicKeyInfo)}
	if strings.Join(pins, ",") != strings.Join(want, ",") {
		t.Errorf("pins %v, want leaf then intermediate %v", pins, want)
	}

	// Verification is normal WebPKI: an untrusted chain gives no pins.
	p.setRootCAs(x509.NewCertPool())
	p.pins = map[string]pinEntry{}
	if pins := p.cachePins(context.Background(), hp); len(pins) != 0 {
		t.Errorf("pins from an unverified chain: %v", pins)
	}
}

func makeCert(t *testing.T, cn string, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, ca bool) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  ca,
	}
	if ca {
		tmpl.KeyUsage = x509.KeyUsageCertSign
	} else {
		tmpl.KeyUsage = x509.KeyUsageDigitalSignature
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func TestSingleObject(t *testing.T) {
	for raw, want := range map[string]bool{
		"osdf:///ns/a":                 true,
		"osdf:///ns/a?directread":      true,
		"osdf:///ns/dir/":              false,
		"osdf:///ns/dir?recursive":     false,
		"osdf:///ns/dir?recursive=yes": false,
		"osdf:///ns/a.tar?pack=auto":   false,
		"osdf:///ns/a?x=1&pack=tar":    false,
	} {
		if got := singleObject(raw); got != want {
			t.Errorf("singleObject(%q) = %v", raw, got)
		}
	}
}
