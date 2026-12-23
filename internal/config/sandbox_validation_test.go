package config

import (
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
)

func TestSandboxValidationDefaults(t *testing.T) {
	cfg, err := LoadFrom(newCondorConfig(t, nil))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	sv := cfg.SandboxValidation
	if sv.Mode != sandboxcheck.ModeObserving {
		t.Errorf("default mode = %q, want observing", sv.Mode)
	}
	if sv.RequestRate != 1 || !sv.Probe || sv.TTL != 10*time.Minute || sv.HoldLimit != 100 {
		t.Errorf("defaults = %+v", sv)
	}
	if sv.OSDFDiscoveryURL != "https://osg-htc.org" {
		t.Errorf("OSDFDiscoveryURL = %q", sv.OSDFDiscoveryURL)
	}
}

func TestSandboxValidationMacros(t *testing.T) {
	cfg, err := LoadFrom(newCondorConfig(t, map[string]string{
		"PELICAN_MANAGER_SANDBOX_VALIDATION":   "enforcing",
		"PELICAN_MANAGER_SANDBOX_REQUEST_RATE": "0.5",
		"PELICAN_MANAGER_SANDBOX_PROBE":        "false",
		"PELICAN_MANAGER_SANDBOX_CHECK_TTL":    "2m",
		"PELICAN_MANAGER_SANDBOX_HOLD_LIMIT":   "7",
		"PELICAN_MANAGER_OSDF_DISCOVERY_URL":   "http://127.0.0.1:8080/",
		"SEC_CREDENTIAL_DIRECTORY_OAUTH":       "/var/lib/condor/oauth_credentials",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	sv := cfg.SandboxValidation
	if sv.Mode != sandboxcheck.ModeEnforcing || sv.RequestRate != 0.5 || sv.Probe || sv.TTL != 2*time.Minute || sv.HoldLimit != 7 {
		t.Errorf("parsed = %+v", sv)
	}
	if sv.OSDFDiscoveryURL != "http://127.0.0.1:8080" || sv.CredentialDir != "/var/lib/condor/oauth_credentials" {
		t.Errorf("parsed = %+v", sv)
	}

	for macro, bad := range map[string]string{
		"PELICAN_MANAGER_SANDBOX_VALIDATION":   "maybe",
		"PELICAN_MANAGER_SANDBOX_REQUEST_RATE": "-1",
		"PELICAN_MANAGER_SANDBOX_PROBE":        "perhaps",
		"PELICAN_MANAGER_SANDBOX_HOLD_LIMIT":   "lots",
	} {
		if _, err := LoadFrom(newCondorConfig(t, map[string]string{macro: bad})); err == nil {
			t.Errorf("%s = %q accepted", macro, bad)
		}
	}
}
