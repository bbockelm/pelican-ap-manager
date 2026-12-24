package config

import (
	"strings"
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
	if sv.RequestRate != 1 || !sv.Probe || sv.TTL != 10*time.Minute || sv.HoldLimit != 100 || sv.ConfirmDelay != 5*time.Minute {
		t.Errorf("defaults = %+v", sv)
	}
	if sv.OSDFDiscoveryURL != "https://osg-htc.org" {
		t.Errorf("OSDFDiscoveryURL = %q", sv.OSDFDiscoveryURL)
	}
	if len(sv.Federations) != 1 || sv.Federations[0] != "osg-htc.org" {
		t.Errorf("Federations = %v, want [osg-htc.org]", sv.Federations)
	}
	if len(sv.EnforceUsers) != 0 {
		t.Errorf("EnforceUsers = %v, want empty (every owner)", sv.EnforceUsers)
	}
}

func TestSandboxValidationMacros(t *testing.T) {
	cfg, err := LoadFrom(newCondorConfig(t, map[string]string{
		"PELICAN_MANAGER_SANDBOX_VALIDATION":               "enforcing",
		"PELICAN_MANAGER_SANDBOX_REQUEST_RATE":             "0.5",
		"PELICAN_MANAGER_SANDBOX_PROBE":                    "false",
		"PELICAN_MANAGER_SANDBOX_CHECK_TTL":                "2m",
		"PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY":            "90s",
		"PELICAN_MANAGER_SANDBOX_HOLD_LIMIT":               "7",
		"PELICAN_MANAGER_OSDF_DISCOVERY_URL":               "https://127.0.0.1:8443/",
		"PELICAN_MANAGER_SANDBOX_FEDERATIONS":              "https://Fed.Example.org:443/, 127.0.0.1:8443 other.example",
		"SEC_CREDENTIAL_DIRECTORY_OAUTH":                   "/var/lib/condor/oauth_credentials",
		"PELICAN_MANAGER_SANDBOX_VALIDATION_ENFORCE_USERS": "alice, bob carol,alice",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	sv := cfg.SandboxValidation
	if sv.Mode != sandboxcheck.ModeEnforcing || sv.RequestRate != 0.5 || sv.Probe || sv.TTL != 2*time.Minute || sv.HoldLimit != 7 || sv.ConfirmDelay != 90*time.Second {
		t.Errorf("parsed = %+v", sv)
	}
	if sv.OSDFDiscoveryURL != "https://127.0.0.1:8443" || sv.CredentialDir != "/var/lib/condor/oauth_credentials" {
		t.Errorf("parsed = %+v", sv)
	}
	if got := strings.Join(sv.Federations, ","); got != "fed.example.org,127.0.0.1:8443,other.example" {
		t.Errorf("Federations = %q", got)
	}
	if got := strings.Join(sv.EnforceUsers, ","); got != "alice,bob,carol" {
		t.Errorf("EnforceUsers = %q, want alice,bob,carol", got)
	}

	for macro, bad := range map[string]string{
		"PELICAN_MANAGER_SANDBOX_VALIDATION":    "maybe",
		"PELICAN_MANAGER_SANDBOX_REQUEST_RATE":  "-1",
		"PELICAN_MANAGER_SANDBOX_PROBE":         "perhaps",
		"PELICAN_MANAGER_SANDBOX_HOLD_LIMIT":    "lots",
		"PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY": "soon",
	} {
		if _, err := LoadFrom(newCondorConfig(t, map[string]string{macro: bad})); err == nil {
			t.Errorf("%s = %q accepted", macro, bad)
		}
	}
}
