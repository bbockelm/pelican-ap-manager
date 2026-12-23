package hookapi

import "sync/atomic"

// Stats are cumulative counters since start.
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
}

type counters struct {
	requests, denied, budgetExpired, cachesChosen, pinsCaptured, checksums  atomic.Int64
	prestagesStarted, prestagesCompleted, prestagesSkipped, cacheMismatches atomic.Int64
	failuresIssued, rateLimited, outbound, hintNotHonored                   atomic.Int64
}

func (c *counters) snapshot() Stats {
	return Stats{
		Requests:           c.requests.Load(),
		Denied:             c.denied.Load(),
		BudgetExpired:      c.budgetExpired.Load(),
		CachesChosen:       c.cachesChosen.Load(),
		PinsCaptured:       c.pinsCaptured.Load(),
		ChecksumsObtained:  c.checksums.Load(),
		PrestagesStarted:   c.prestagesStarted.Load(),
		PrestagesCompleted: c.prestagesCompleted.Load(),
		PrestagesSkipped:   c.prestagesSkipped.Load(),
		CacheMismatches:    c.cacheMismatches.Load(),
		FailuresIssued:     c.failuresIssued.Load(),
		RateLimited:        c.rateLimited.Load(),
		OutboundRequests:   c.outbound.Load(),
		HintNotHonored:     c.hintNotHonored.Load(),
	}
}
