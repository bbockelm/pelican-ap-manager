package config

import (
	"testing"
	"time"
)

func TestShadowHookDefaults(t *testing.T) {
	cfg, err := LoadFrom(newCondorConfig(t, map[string]string{"LOCK": "/var/lock/condor"}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	h := cfg.ShadowHook
	if h.Socket != "/var/lock/condor/pelican_man_hook.sock" || h.RequestRate != 1 || h.Budget != time.Minute ||
		h.Caches != 2 || h.ChecksumTTL != 30*time.Second || h.MaxPrestages != 16 ||
		len(h.LocationAttrs) != 1 || h.LocationAttrs[0] != "MachineAttrPelicanClientLocation0" {
		t.Errorf("defaults = %+v", h)
	}
}

func TestShadowHookMacros(t *testing.T) {
	cfg, err := LoadFrom(newCondorConfig(t, map[string]string{
		"PELICAN_MANAGER_HOOK_SOCKET":         "/run/pm.sock",
		"PELICAN_MANAGER_HOOK_REQUEST_RATE":   "0.5",
		"PELICAN_MANAGER_HOOK_TIME_BUDGET":    "30s",
		"PELICAN_MANAGER_HOOK_CACHES":         "3",
		"PELICAN_MANAGER_HOOK_CHECKSUM_TTL":   "2m",
		"PELICAN_MANAGER_HOOK_LOCATION_ATTRS": "MachineAttrA0, MachineAttrB0",
		"PELICAN_MANAGER_HOOK_MAX_PRESTAGES":  "4",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	h := cfg.ShadowHook
	if h.Socket != "/run/pm.sock" || h.RequestRate != 0.5 || h.Budget != 30*time.Second || h.Caches != 3 ||
		h.ChecksumTTL != 2*time.Minute || h.MaxPrestages != 4 || len(h.LocationAttrs) != 2 || h.LocationAttrs[1] != "MachineAttrB0" {
		t.Errorf("parsed = %+v", h)
	}
	for macro, bad := range map[string]string{
		"PELICAN_MANAGER_HOOK_REQUEST_RATE": "-1",
		"PELICAN_MANAGER_HOOK_TIME_BUDGET":  "soon",
		"PELICAN_MANAGER_HOOK_CACHES":       "two",
	} {
		if _, err := LoadFrom(newCondorConfig(t, map[string]string{macro: bad})); err == nil {
			t.Errorf("%s = %q accepted", macro, bad)
		}
	}
}

func TestShadowHookDisabledByEmptySocket(t *testing.T) {
	cfg, err := LoadFrom(newCondorConfig(t, map[string]string{"LOCK": "/var/lock/condor", "PELICAN_MANAGER_HOOK_SOCKET": ""}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.ShadowHook.Socket != "" {
		t.Errorf("socket %q, want disabled", cfg.ShadowHook.Socket)
	}
}
