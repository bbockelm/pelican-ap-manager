package daemon

import (
	"testing"
	"time"
)

// A daemon with no configured schedd name names its ads after the schedd's
// host, not "local" or "unknown".
func TestAdsUseTheAdvertisedSchedd(t *testing.T) {
	svc := &Service{adSequence: map[string]int{}, startTime: time.Unix(1700000000, 0),
		advertiseInterval: time.Minute, pollInterval: 30 * time.Second}
	svc.SetAdvertisedSchedd("ap1.example.org")

	ad := svc.buildManagerAd(time.Unix(1700000600, 0))
	if ad["Name"] != "pelican-man@ap1_example_org" {
		t.Errorf("manager ad Name = %#v", ad["Name"])
	}
	if ad["ScheddName"] != "ap1.example.org" {
		t.Errorf("manager ad ScheddName = %#v", ad["ScheddName"])
	}
	if got := svc.staticLimitAdName("limit_test"); got != "ap1_example_org_limit_static_limit_test" {
		t.Errorf("static limit ad name = %q", got)
	}
	if got := svc.sandboxValidationAdName(); got != "pelican-sandbox-validation@ap1_example_org" {
		t.Errorf("validation ad name = %q", got)
	}
	// The limit tag still comes from the configured name alone.
	if svc.scheddName != "" {
		t.Errorf("scheddName = %q, want empty", svc.scheddName)
	}
}

// A configured schedd name is what the ads carry until something else is set.
func TestAdsUseTheConfiguredScheddName(t *testing.T) {
	svc := &Service{scheddName: "ap.example", adSequence: map[string]int{}}
	svc.SetAdvertisedSchedd("")
	if got := svc.advertisedSchedd(); got != "ap.example" {
		t.Errorf("advertisedSchedd = %q, want ap.example", got)
	}
}
