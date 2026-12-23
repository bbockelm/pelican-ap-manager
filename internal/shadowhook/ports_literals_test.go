package shadowhook

import (
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

func TestPortsOutsideRangeAreRejected(t *testing.T) {
	pin := SPKIPin([]byte("k"))
	for _, u := range []string{"https://c.example:0", "https://c.example:65536", "https://c.example:99999", "https://c.example:+443", "https://:443"} {
		if c, ok := CacheBase(u); ok {
			t.Errorf("CacheBase(%q) = %q", u, c)
		}
		if hp := CacheHostPort(u); hp != "" {
			t.Errorf("CacheHostPort(%q) = %q", u, hp)
		}
	}
	if got := ParseCacheList("https://c.example:99999, https://d.example:8443"); len(got) != 1 || got[0] != "https://d.example:8443" {
		t.Errorf("ParseCacheList = %v", got)
	}
	for _, hp := range []string{"c.example:99999", "c.example:0", "c.example:-1"} {
		if _, err := ParsePins(hp + "=" + pin); err == nil {
			t.Errorf("ParsePins accepted %s", hp)
		}
		if _, ok := EncodePinEntry(CachePins{HostPort: hp, Pins: []string{pin}}); ok {
			t.Errorf("EncodePinEntry accepted %s", hp)
		}
	}
	if _, err := ParsePins("c.example:65535=" + pin); err != nil {
		t.Errorf("port 65535 rejected: %v", err)
	}
}

func TestRequestFromJobAdReadsOnlyLiterals(t *testing.T) {
	ad, err := classad.ParseOld("ClusterId = 3\nProcId = 1\nMachineAttrA0 = \"lat=1,long=2\"\nMachineAttrB0 = strcat(\"ip=\", \"128.104.1.1\")\nStartdIpAddr = strcat(\"<\", \"1.2.3.4:9618>\")\n")
	if err != nil {
		t.Fatal(err)
	}
	req, err := RequestFromJobAd(ad)
	if err != nil {
		t.Fatal(err)
	}
	if req.Cluster != 3 || req.Proc != 1 || req.EP.MachineAttrs["MachineAttrA0"] != "lat=1,long=2" {
		t.Errorf("request %+v", req)
	}
	if _, ok := req.EP.MachineAttrs["MachineAttrB0"]; ok || req.EP.StartdIPAddr != "" {
		t.Errorf("evaluated an expression: %+v", req.EP)
	}
	ad, _ = classad.ParseOld("ClusterId = 1 + 2\nProcId = 0\n")
	if _, err := RequestFromJobAd(ad); err == nil {
		t.Error("accepted an expression ClusterId")
	}
}
