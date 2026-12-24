package hookapi

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// Stats are cumulative counters since start, plus the latency of recent
// answers.
type Stats struct {
	Requests           int64
	Denied             int64
	BudgetExpired      int64
	CachesChosen       int64
	PinsCaptured       int64
	ChecksumsObtained  int64
	PrestagesStarted   int64
	PrestagesCompleted int64
	PrestagesSkipped   int64
	CacheMismatches    int64
	FailuresIssued     int64
	RateLimited        int64
	OutboundRequests   int64
	HintNotHonored     int64

	// Answers counts answers by their Status (shadowhook.Status*). A
	// status pelican-man never sends ("unavailable" is the hook's own) is
	// absent.
	Answers map[string]int64
	// Inputs are the single-object inputs prepared; ChecksumsReported of
	// them were answered with an origin checksum. ChecksumLookupsFailed
	// counts origin checksum lookups that ended without one.
	Inputs                int64
	ChecksumsReported     int64
	ChecksumLookupsFailed int64

	// LastAnswer is when the last answer was sent; zero before the first.
	LastAnswer time.Time
	// Latency over the last LatencySamples answers (at most
	// latencyWindow), arrival to answer.
	LatencySamples int
	LatencyP50     time.Duration
	LatencyP90     time.Duration
	LatencyMax     time.Duration
}

// answerStatuses are the statuses the API sends, in the order they are
// reported.
var answerStatuses = []string{
	shadowhook.StatusOK, shadowhook.StatusPartial, shadowhook.StatusFailed,
	shadowhook.StatusDenied, shadowhook.StatusUnknownJob, shadowhook.StatusError,
}

// latencyWindow is how many recent answers the latency figures cover.
const latencyWindow = 1000

type counters struct {
	requests, denied, budgetExpired, cachesChosen, pinsCaptured, checksums  atomic.Int64
	prestagesStarted, prestagesCompleted, prestagesSkipped, cacheMismatches atomic.Int64
	failuresIssued, rateLimited, outbound, hintNotHonored                   atomic.Int64
	inputs, checksumsReported, checksumLookupsFailed                        atomic.Int64

	answerMu   sync.Mutex
	answers    map[string]int64
	lastAnswer time.Time
	latency    [latencyWindow]time.Duration
	latencyN   int // answers recorded, saturating at latencyWindow
	latencyAt  int // next slot to write
}

// answered records one answer: its status and how long it took.
func (c *counters) answered(status string, took time.Duration, at time.Time) {
	c.answerMu.Lock()
	defer c.answerMu.Unlock()
	if c.answers == nil {
		c.answers = map[string]int64{}
	}
	c.answers[status]++
	c.lastAnswer = at
	c.latency[c.latencyAt] = took
	c.latencyAt = (c.latencyAt + 1) % latencyWindow
	c.latencyN = min(c.latencyN+1, latencyWindow)
}

func (c *counters) snapshot() Stats {
	st := Stats{
		Requests:              c.requests.Load(),
		Denied:                c.denied.Load(),
		BudgetExpired:         c.budgetExpired.Load(),
		CachesChosen:          c.cachesChosen.Load(),
		PinsCaptured:          c.pinsCaptured.Load(),
		ChecksumsObtained:     c.checksums.Load(),
		PrestagesStarted:      c.prestagesStarted.Load(),
		PrestagesCompleted:    c.prestagesCompleted.Load(),
		PrestagesSkipped:      c.prestagesSkipped.Load(),
		CacheMismatches:       c.cacheMismatches.Load(),
		FailuresIssued:        c.failuresIssued.Load(),
		RateLimited:           c.rateLimited.Load(),
		OutboundRequests:      c.outbound.Load(),
		HintNotHonored:        c.hintNotHonored.Load(),
		Inputs:                c.inputs.Load(),
		ChecksumsReported:     c.checksumsReported.Load(),
		ChecksumLookupsFailed: c.checksumLookupsFailed.Load(),
		Answers:               map[string]int64{},
	}
	c.answerMu.Lock()
	for _, s := range answerStatuses {
		st.Answers[s] = c.answers[s]
	}
	st.LastAnswer = c.lastAnswer
	recent := slices.Clone(c.latency[:c.latencyN])
	c.answerMu.Unlock()

	if len(recent) > 0 {
		slices.Sort(recent)
		st.LatencySamples = len(recent)
		st.LatencyP50 = nearestRank(recent, 0.5)
		st.LatencyP90 = nearestRank(recent, 0.9)
		st.LatencyMax = recent[len(recent)-1]
	}
	return st
}

// nearestRank is the q-quantile of sorted by the nearest-rank method.
func nearestRank(sorted []time.Duration, q float64) time.Duration {
	i := int(q*float64(len(sorted))+0.999999) - 1
	return sorted[min(max(i, 0), len(sorted)-1)]
}
