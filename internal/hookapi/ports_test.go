package hookapi

import (
	"context"
	"strings"
	"testing"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// TestPinPortOutOfRangeIsNotEmitted: an EP-local cache on port 99999 must
// not reach PelicanCachePins, which the plugin would reject whole.
func TestPinPortOutOfRangeIsNotEmitted(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	pin := shadowhook.SPKIPin([]byte("local"))
	ep := locationEP("ip=128.104.1.1")
	ep.MachineAttrs[shadowhook.MachineAttr(shadowhook.MachineLocalCaches)] = "https://local.invalid:99999"
	ep.MachineAttrs[shadowhook.MachineAttr(shadowhook.MachineLocalCachePins)] = "local.invalid:99999=" + pin
	resp := p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), ep)
	ad, _ := shadowhook.BuildAd(resp)
	v, _ := ad.EvaluateAttrString(shadowhook.AttrCachePins)
	t.Logf("PelicanCachePins = %q", v)
	if strings.Contains(v, ":99999=") {
		t.Errorf("emitted a pin entry with port 99999 alongside %d director-cache entries; the plugin rejects the whole value", len(resp.Pins)-1)
	}
}
