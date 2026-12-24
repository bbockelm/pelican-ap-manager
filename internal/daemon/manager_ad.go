package daemon

import (
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
)

// SetVersion records the version the PelicanManager ad reports.
func (s *Service) SetVersion(v string) {
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	s.version = v
}

// buildManagerAd returns the PelicanManager ad: the daemon itself, and what
// each of its features is set to do.
func (s *Service) buildManagerAd(now time.Time) map[string]any {
	schedd := s.scheddName
	if schedd == "" {
		schedd = "local"
	}
	name := "pelican-man@" + sanitizeLabel(schedd)

	validation := string(sandboxcheck.ModeOff)
	if c := s.sandboxChecker(); c != nil {
		validation = string(c.Config().Mode)
	}
	s.ruleMu.RLock()
	version := s.version
	hook := "off"
	if s.shadowHook != nil {
		hook = "on"
	}
	s.ruleMu.RUnlock()

	return map[string]any{
		"Name":                  name,
		"MyType":                "PelicanManager",
		"UpdateSequenceNumber":  s.getNextSequence(name),
		"DaemonStartTime":       s.startTime.Unix(),
		"ScheddName":            s.scheddName,
		"PelicanManagerVersion": version,
		"LastAdvertiseTime":     now.Unix(),
		"AdvertiseInterval":     int64(s.advertiseInterval.Seconds()),
		"PollInterval":          int64(s.pollInterval.Seconds()),
		"RateLimitMode":         string(s.enforcement()),
		"SandboxValidationMode": validation,
		"ShadowHookMode":        hook,
	}
}
