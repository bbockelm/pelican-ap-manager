package config

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/bbockelm/pelican-ap-manager/internal/hookapi"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
	condorconfig "github.com/htcondor/golang-htcondor/config"
)

const (
	macroHookSocket        = "PELICAN_MANAGER_HOOK_SOCKET"
	macroHookRequestRate   = "PELICAN_MANAGER_HOOK_REQUEST_RATE"
	macroHookTimeBudget    = "PELICAN_MANAGER_HOOK_TIME_BUDGET"
	macroHookCaches        = "PELICAN_MANAGER_HOOK_CACHES"
	macroHookChecksumTTL   = "PELICAN_MANAGER_HOOK_CHECKSUM_TTL"
	macroHookLocationAttrs = "PELICAN_MANAGER_HOOK_LOCATION_ATTRS"
	macroHookMaxPrestages  = "PELICAN_MANAGER_HOOK_MAX_PRESTAGES"
)

// loadShadowHook reads the hook API settings. The socket defaults to
// $(LOCK)/pelican_man_hook.sock; set PELICAN_MANAGER_HOOK_SOCKET empty to
// disable the API.
func loadShadowHook(cfg *condorconfig.Config) (hookapi.Config, error) {
	h := hookapi.DefaultConfig()
	if v, ok := cfg.Get(macroHookSocket); ok {
		h.Socket = strings.TrimSpace(v)
	} else if lock := firstStringMacro(cfg, "LOCK"); lock != "" {
		h.Socket = filepath.Join(strings.TrimSpace(lock), shadowhook.DefaultSocketName)
	}
	if v := firstStringMacro(cfg, macroHookRequestRate); v != "" {
		r, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || r < 0 {
			return h, fmt.Errorf("invalid %s: %q is not a non-negative number", macroHookRequestRate, v)
		}
		h.RequestRate = r
	}
	if d, err := parseDurationMacro(cfg, macroHookTimeBudget); err != nil {
		return h, fmt.Errorf("invalid %s: %w", macroHookTimeBudget, err)
	} else if d > 0 {
		h.Budget = d
	}
	if d, err := parseDurationMacro(cfg, macroHookChecksumTTL); err != nil {
		return h, fmt.Errorf("invalid %s: %w", macroHookChecksumTTL, err)
	} else if d > 0 {
		h.ChecksumTTL = d
	}
	for _, m := range []struct {
		name string
		dst  *int
	}{{macroHookCaches, &h.Caches}, {macroHookMaxPrestages, &h.MaxPrestages}} {
		if v := firstStringMacro(cfg, m.name); v != "" {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil || n < 0 {
				return h, fmt.Errorf("invalid %s: %q is not a non-negative integer", m.name, v)
			}
			*m.dst = n
		}
	}
	if v, ok := cfg.Get(macroHookLocationAttrs); ok {
		h.LocationAttrs = strings.FieldsFunc(v, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' })
	}
	return h, nil
}
