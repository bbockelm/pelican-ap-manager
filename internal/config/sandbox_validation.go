package config

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	condorconfig "github.com/htcondor/golang-htcondor/config"
)

const (
	macroSandboxValidation   = "PELICAN_MANAGER_SANDBOX_VALIDATION"
	macroSandboxRequestRate  = "PELICAN_MANAGER_SANDBOX_REQUEST_RATE"
	macroSandboxProbe        = "PELICAN_MANAGER_SANDBOX_PROBE"
	macroSandboxCheckTTL     = "PELICAN_MANAGER_SANDBOX_CHECK_TTL"
	macroSandboxConfirmDelay = "PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY"
	macroSandboxHoldLimit    = "PELICAN_MANAGER_SANDBOX_HOLD_LIMIT"
	macroOSDFDiscoveryURL    = "PELICAN_MANAGER_OSDF_DISCOVERY_URL"
	macroSandboxFederations  = "PELICAN_MANAGER_SANDBOX_FEDERATIONS"
	macroSandboxEnforceUsers = "PELICAN_MANAGER_SANDBOX_VALIDATION_ENFORCE_USERS"
	macroCredentialDirectory = "SEC_CREDENTIAL_DIRECTORY_OAUTH"
)

// SandboxValidation configures the input checks on idle jobs.
type SandboxValidation struct {
	sandboxcheck.Config
	// OSDFDiscoveryURL is the federation root for osdf:// and stash:// URLs.
	OSDFDiscoveryURL string
	// Federations are the discovery hosts the checks may contact, normalized
	// to host[:port]; the OSDF discovery host when unset.
	Federations []string
	// CredentialDir is HTCondor's SEC_CREDENTIAL_DIRECTORY_OAUTH.
	CredentialDir string
}

func loadSandboxValidation(cfg *condorconfig.Config) (SandboxValidation, error) {
	sv := SandboxValidation{
		Config:           sandboxcheck.DefaultConfig(),
		OSDFDiscoveryURL: sandboxcheck.DefaultOSDFDiscoveryURL,
		CredentialDir:    firstStringMacro(cfg, macroCredentialDirectory),
	}
	if v := firstStringMacro(cfg, macroSandboxValidation); v != "" {
		mode, err := sandboxcheck.ParseMode(v)
		if err != nil {
			return sv, fmt.Errorf("invalid %s: %w", macroSandboxValidation, err)
		}
		sv.Mode = mode
	}
	if v := firstStringMacro(cfg, macroSandboxRequestRate); v != "" {
		r, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || r < 0 {
			return sv, fmt.Errorf("invalid %s: %q is not a non-negative number", macroSandboxRequestRate, v)
		}
		sv.RequestRate = r
	}
	if v := firstStringMacro(cfg, macroSandboxProbe); v != "" {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return sv, fmt.Errorf("invalid %s: %q is not a boolean", macroSandboxProbe, v)
		}
		sv.Probe = b
	}
	if d, err := parseDurationMacro(cfg, macroSandboxCheckTTL); err != nil {
		return sv, fmt.Errorf("invalid %s: %w", macroSandboxCheckTTL, err)
	} else if d > 0 {
		sv.TTL = d
	}
	if d, err := parseDurationMacro(cfg, macroSandboxConfirmDelay); err != nil {
		return sv, fmt.Errorf("invalid %s: %w", macroSandboxConfirmDelay, err)
	} else if d > 0 {
		sv.ConfirmDelay = d
	}
	if v := firstStringMacro(cfg, macroSandboxHoldLimit); v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 0 {
			return sv, fmt.Errorf("invalid %s: %q is not a non-negative integer", macroSandboxHoldLimit, v)
		}
		sv.HoldLimit = n
	}
	if v := firstStringMacro(cfg, macroOSDFDiscoveryURL); v != "" {
		sv.OSDFDiscoveryURL = strings.TrimSuffix(strings.TrimSpace(v), "/")
	}
	if v := firstStringMacro(cfg, macroSandboxFederations); v != "" {
		for _, f := range splitList(v) {
			h := sandboxcheck.NormalizeFederationHost(f)
			if h == "" {
				return sv, fmt.Errorf("invalid %s: %q is not a host", macroSandboxFederations, f)
			}
			sv.Federations = append(sv.Federations, h)
		}
	}
	if len(sv.Federations) == 0 {
		sv.Federations = []string{sandboxcheck.NormalizeFederationHost(sv.OSDFDiscoveryURL)}
	}
	for _, u := range splitList(firstStringMacro(cfg, macroSandboxEnforceUsers)) {
		if !slices.Contains(sv.EnforceUsers, u) {
			sv.EnforceUsers = append(sv.EnforceUsers, u)
		}
	}
	return sv, nil
}

// splitList splits a list macro on commas and whitespace.
func splitList(v string) []string {
	return strings.FieldsFunc(v, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
}
