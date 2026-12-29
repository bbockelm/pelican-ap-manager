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

// SetAdvertisedSchedd sets the schedd name the daemon's ads carry in their
// Name and ScheddName (config.AdvertisedSchedd). Call it before Run. Limit
// tags are unaffected.
func (s *Service) SetAdvertisedSchedd(name string) {
	if name != "" {
		s.adSchedd = name
	}
}

// advertisedSchedd is the schedd name the ads carry.
func (s *Service) advertisedSchedd() string {
	if s.adSchedd != "" {
		return s.adSchedd
	}
	return s.scheddName
}

// buildManagerAd returns the PelicanManager ad: the daemon itself, and what
// each of its features is set to do.
func (s *Service) buildManagerAd(now time.Time) map[string]any {
	schedd := s.advertisedSchedd()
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
		"ScheddName":            s.advertisedSchedd(),
		"PelicanManagerVersion": version,
		"LastAdvertiseTime":     now.Unix(),
		"AdvertiseInterval":     int64(s.advertiseInterval.Seconds()),
		"PollInterval":          int64(s.pollInterval.Seconds()),
		"RateLimitMode":         string(s.enforcement()),
		"SandboxValidationMode": validation,
		"ShadowHookMode":        hook,
	}
}
