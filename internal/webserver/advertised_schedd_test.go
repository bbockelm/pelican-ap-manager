package webserver

import (
	"testing"

	pelicanconfig "github.com/bbockelm/pelican-ap-manager/internal/config"
	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// The status page selects pelican-man's ads by the ScheddName pelican-man
// advertises, which with no schedd name configured is the host's name.
func TestStatusPageSelectsTheAdvertisedSchedd(t *testing.T) {
	t.Setenv("CONDOR_CONFIG", "ONLY_ENV")
	condorCfg, err := condorconfig.New()
	if err != nil {
		t.Fatalf("condor config: %v", err)
	}
	condorCfg.Set("FULL_HOSTNAME", "ap1.example.org")
	cfg, err := LoadConfig(condorCfg)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ScheddName != "ap1.example.org" || cfg.ScheddName != pelicanconfig.AdvertisedSchedd(condorCfg) {
		t.Errorf("ScheddName = %q, want ap1.example.org", cfg.ScheddName)
	}
}
