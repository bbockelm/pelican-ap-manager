// Package hookapi is pelican-man's local API for the shadow prepare-job hook:
// a Unix-socket HTTP server that authenticates callers by their socket peer
// credentials, and the per-job preparation it runs -- sandbox readiness,
// cache selection for the execution point, cache TLS key pins, origin
// checksums and cache prestaging -- within a time budget and one request
// rate limit.
package hookapi

import (
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// Config tunes the hook API.
type Config struct {
	// Socket is the Unix socket path; empty disables the API.
	Socket string
	// RequestRate bounds outbound requests (director, origin, cache) per
	// second across all hook requests. Zero sends none.
	RequestRate float64
	// Budget is how long one hook request may take.
	Budget time.Duration
	// Caches is how many caches to choose through the director.
	Caches int
	// ChecksumTTL is how long an origin checksum is used after it was
	// observed. An older one is never reported.
	ChecksumTTL time.Duration
	// LocationAttrs are the job-ad attributes, in order, whose value may be
	// an X-Pelican-Client-Location hint for the execution point.
	LocationAttrs []string
	// MaxPrestages caps the prestage requests in flight, including those
	// that continue after a hook request has answered.
	MaxPrestages int
}

// DefaultConfig returns the defaults; Socket is set by the caller.
func DefaultConfig() Config {
	return Config{
		RequestRate:   1,
		Budget:        60 * time.Second,
		Caches:        2,
		ChecksumTTL:   5 * time.Minute,
		LocationAttrs: []string{shadowhook.MachineAttr(shadowhook.MachineClientLocation)},
		MaxPrestages:  16,
	}
}

// Fixed lifetimes and bounds.
const (
	// sortTTL is how long the director's cache order for a (federation,
	// namespace, location) is reused.
	sortTTL = 5 * time.Minute
	// pinTTL is how long a cache's pins are reused.
	pinTTL = time.Hour
	// discoveryTTL bounds how long a federation's discovery is assumed
	// cached by the prober.
	discoveryTTL = 30 * time.Minute
	// appliedHeaderTTL is how long a director that sent
	// X-Pelican-Client-Location-Applied is not asked for debug output.
	appliedHeaderTTL = 24 * time.Hour
	// failureTTL is how long a failed lookup is remembered.
	failureTTL = time.Minute
	// prestageMaxDuration bounds one prestage, including the time it
	// continues after the hook request answered.
	prestageMaxDuration = 10 * time.Minute
	// answerMargin is kept back from the budget to assemble and send the
	// answer.
	answerMargin = 500 * time.Millisecond
	// maxConcurrentPerUID and maxConcurrent bound hook requests in flight.
	maxConcurrentPerUID = 8
	maxConcurrent       = 64
	// checksumWorkers bounds one request's concurrent checksum lookups, so
	// under the rate limit objects finish one at a time instead of all
	// starting and none finishing.
	checksumWorkers = 4
)

// burstFor sizes the token bucket: ten seconds of requests, at least one.
func burstFor(r float64) int {
	b := int(r * 10)
	if b < 1 {
		b = 1
	}
	return b
}
