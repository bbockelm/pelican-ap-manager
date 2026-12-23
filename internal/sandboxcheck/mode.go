// Package sandboxcheck validates the Pelican/OSDF inputs of idle jobs before
// they match: that each object exists, and that a credential the transfer
// plugin would present can read it. Jobs whose inputs definitively cannot work
// are reported, and in enforcing mode put on hold.
//
// The verdicts are kept per job and per input URL, so a caller other than the
// hold loop -- a shadow prepare-job hook asking "is this job's sandbox ready?"
// -- can read them through Checker.JobVerdict and Checker.URLVerdicts.
package sandboxcheck

import (
	"fmt"
	"strings"
)

// Mode is the validation posture.
type Mode string

const (
	// ModeOff disables validation entirely: no requests, no verdicts.
	ModeOff Mode = "off"
	// ModeObserving validates and publishes which jobs would be held, and holds
	// nothing.
	ModeObserving Mode = "observing"
	// ModeEnforcing validates and holds jobs whose inputs definitively fail.
	ModeEnforcing Mode = "enforcing"
)

// ParseMode reads a Mode from configuration.
func ParseMode(raw string) (Mode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "off", "disabled", "false", "no", "none":
		return ModeOff, nil
	case "observing", "observe", "monitor", "monitoring", "dryrun", "dry-run":
		return ModeObserving, nil
	case "enforcing", "enforce", "active":
		return ModeEnforcing, nil
	default:
		return "", fmt.Errorf("unknown sandbox validation mode %q (want %q, %q or %q)", raw, ModeOff, ModeObserving, ModeEnforcing)
	}
}
