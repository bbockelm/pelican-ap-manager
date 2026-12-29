package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/bbockelm/pelican-ap-manager/internal/config"
	"github.com/bbockelm/pelican-ap-manager/internal/control"
	"github.com/bbockelm/pelican-ap-manager/internal/director"
	"github.com/bbockelm/pelican-ap-manager/internal/hookapi"
	"github.com/bbockelm/pelican-ap-manager/internal/jobqueue"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/state"
	"github.com/bbockelm/pelican-ap-manager/internal/stats"
	"github.com/bbockelm/pelican-ap-manager/internal/store"
	htcondor "github.com/htcondor/golang-htcondor"
	condorconfig "github.com/htcondor/golang-htcondor/config"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

const (
	// earlyPollFloor is the shortest gap between reads triggered by a record
	// arriving rather than by the poll interval. It bounds the cost of a busy
	// pool -- one extra read per floor, whatever the arrival rate -- and bounds
	// the latency it buys, since a record waits at most this long.
	earlyPollFloor = time.Second

	jobEpochRetention      = 24 * time.Hour
	transferEpochRetention = 24 * time.Hour
)

// Service coordinates polling HTCondor state, maintaining aggregates, and advertising to the collector.
type Service struct {
	condor            condor.CondorClient
	state             *state.State
	statePath         string
	pollInterval      time.Duration
	advertiseInterval time.Duration
	infoPath          string
	scheddName        string
	// adSchedd names the schedd in advertised ads: scheddName, or the host
	// the schedd runs on when no name is configured. See SetAdvertisedSchedd.
	adSchedd      string
	siteAttribute string
	epochLookback time.Duration
	tracker       *stats.Tracker
	jobs          *jobqueue.Mirror
	jobMirrorPath string
	director      *director.Client
	statsWindow   time.Duration
	logger        *htcondorlogging.Logger
	oneshoot      bool
	startTime     time.Time
	controlCfg    control.Config
	limitMgr      *limitManager
	schedd        *htcondor.Schedd
	adSequence    map[string]int // tracks UpdateSequenceNumber per ad Name
	outlierFile   *os.File       // file for logging transfer outliers

	// sandbox validates idle jobs' Pelican inputs; nil when disabled. Guarded
	// by ruleMu.
	sandbox    *sandboxcheck.Checker
	sandboxCfg config.SandboxValidation

	// shadowHook prepares job starts for the shadow hook API; nil when the
	// API is not served. Guarded by ruleMu.
	shadowHook       *hookapi.Preparer
	shadowHookSocket string

	// version is what the PelicanManager ad reports. Guarded by ruleMu.
	version string

	// mode decides what the service does with the limits it derives:
	// ModeEnforcing installs them, ModeObserving computes and publishes them
	// but installs only the operator's static rules. Guarded by ruleMu because
	// a reconfigure can change it under the poll loop.
	mode ratelimit.Mode

	// limitLeaseDuration is how long an installed limit survives without
	// renewal; see limitManager.leaseFor.
	limitLeaseDuration time.Duration

	// rules persists the rate rules -- the operator's static policy and the
	// control loop's own conclusions. Nil when no store is configured, in which
	// case only in-memory dynamic rules are used and nothing survives a
	// restart beyond what the schedd itself still holds.
	rules store.RuleStore

	// stateStore persists the daemon's own working state -- the epoch cursors,
	// the transfer summaries, the control loop's per-pair conclusions. Set by
	// buildService; file-backed unless an htcondordb address is configured.
	stateStore     store.StateStore
	stateStoreDesc string

	// siteWarnings holds, per static rule name, why its site= selector cannot
	// match any machine the collector knows of (see checkSiteRules).
	// siteCheckKey and siteCheckedAt rate-limit the check. Touched only from
	// the advertise cycle.
	siteWarnings  map[string]string
	siteCheckKey  string
	siteCheckedAt time.Time

	// siteChecked holds, per static rule name, the site and attribute its
	// entry in siteWarnings was computed for.
	siteChecked map[string]string

	// heldDynamic are the dynamic rules kept from the last cycle when there is
	// no rule store, so a pair leaving RED keeps its limit for a while.
	heldDynamic []ratelimit.Rule

	// siteAttrWarning says no machine ad defines the site attribute; published
	// on the pair ads, since dynamic rules test it too.
	siteAttrWarning string

	// limitInitErr is why the limit manager could not be built, and
	// uninstalledStatic the static rules that therefore have no limit; both
	// published on the static ads. Touched only from the advertise cycle.
	limitInitErr      string
	uninstalledStatic []ratelimit.Rule

	ruleMu sync.RWMutex
}

// NewService wires up dependencies for the daemon.
func NewService(client condor.CondorClient, st *state.State, statePath string, poll, advertise, epochLookback, statsWindow time.Duration, tracker *stats.Tracker, jobMirror *jobqueue.Mirror, jobMirrorPath string, directorClient *director.Client, logger *htcondorlogging.Logger, infoPath, scheddName, siteAttribute string, oneshot bool) *Service {
	if statsWindow <= 0 {
		statsWindow = time.Hour
	}
	if poll <= 0 {
		poll = 30 * time.Second
	}
	if advertise <= 0 {
		advertise = time.Minute
	}
	if epochLookback <= 0 {
		epochLookback = 24 * time.Hour
	}

	// Open outliers file for logging suspicious transfers
	var outlierFile *os.File
	if statePath != "" {
		outlierPath := filepath.Join(filepath.Dir(statePath), "outliers.jsonl")
		f, err := os.OpenFile(outlierPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			logger.Infof(htcondorlogging.DestinationGeneral, "warning: could not open outliers file %s: %v", outlierPath, err)
		} else {
			outlierFile = f
		}
	}

	// The default state backend is the JSON document at statePath, which is
	// what this did before there was an interface here. buildService replaces it
	// when an htcondordb address is configured. Defaulting rather than leaving
	// it nil matters: a nil store makes saveState a silent no-op, and nothing
	// notices until a restart comes up with no state.
	var stateStore store.StateStore
	stateDesc := "no state store"
	if statePath != "" {
		if fs, err := store.OpenFileStateStore(statePath); err != nil {
			logger.Infof(htcondorlogging.DestinationGeneral, "warning: could not open state file %s: %v", statePath, err)
		} else {
			stateStore, stateDesc = fs, "file "+statePath
		}
	}

	return &Service{
		condor:            client,
		state:             st,
		statePath:         statePath,
		stateStore:        stateStore,
		stateStoreDesc:    stateDesc,
		pollInterval:      poll,
		advertiseInterval: advertise,
		infoPath:          infoPath,
		scheddName:        scheddName,
		siteAttribute:     siteAttribute,
		epochLookback:     epochLookback,
		tracker:           tracker,
		jobs:              jobMirror,
		jobMirrorPath:     jobMirrorPath,
		director:          directorClient,
		statsWindow:       statsWindow,
		logger:            logger,
		oneshoot:          oneshot,
		startTime:         time.Now(),
		controlCfg:        control.DefaultConfig(),
		adSequence:        make(map[string]int),
		outlierFile:       outlierFile,
	}
}

// Printf logs an info message using the underlying HTCondor logger.
func (s *Service) Printf(format string, args ...any) {
	s.logger.Infof(htcondorlogging.DestinationGeneral, format, args...)
}

// Println logs an info message using the underlying HTCondor logger.
func (s *Service) Println(args ...any) {
	s.logger.Info(htcondorlogging.DestinationGeneral, fmt.Sprint(args...))
}

// ReloadConfig updates configuration parameters that can be changed at runtime.
func (s *Service) ReloadConfig(cfg *config.Config) {
	s.pollInterval = cfg.PollInterval
	s.advertiseInterval = cfg.AdvertiseInterval
	s.epochLookback = cfg.EpochLookback
	s.statsWindow = cfg.StatsWindow
	s.infoPath = cfg.InfoPath
	s.Printf("configuration reloaded: poll=%s advertise=%s lookback=%s stats_window=%s info_path=%s",
		s.pollInterval, s.advertiseInterval, s.epochLookback, s.statsWindow, s.infoPath)
}

// Run starts the main polling and advertisement loops until the context is canceled.
func (s *Service) Run(ctx context.Context) error {
	if s.oneshoot {
		s.Printf("pelican-man oneshot: poll=%s advertise=%s stats_window=%s", s.pollInterval, s.advertiseInterval, s.statsWindow)
		return s.runOnce(ctx)
	}
	s.Printf("pelican-man starting: poll=%s advertise=%s stats_window=%s", s.pollInterval, s.advertiseInterval, s.statsWindow)
	s.Printf("site= rules match machine attribute TARGET.%s (PELICAN_MANAGER_SITE_ATTRIBUTE = %s)",
		ratelimit.MachineSiteAttribute(s.siteAttribute), s.siteAttribute)

	pollTicker := time.NewTicker(s.pollInterval)
	advTicker := time.NewTicker(s.advertiseInterval)
	defer pollTicker.Stop()
	defer advTicker.Stop()

	// Lease renewal gets its own timer, derived from the lease rather than from
	// the poll or advertise interval. It used to ride the advertise cycle, which
	// at the default settings is exactly as long as the lease -- so limits
	// lapsed and were reinstalled every minute, leaving gaps in enforcement that
	// nothing reported. The timer only checks; a limit is rewritten when two
	// thirds of its lease have passed.
	renewTicker := s.startLimitRenewal(ctx)
	defer renewTicker.Stop()
	renewEvery := s.renewalInterval()

	// When the mirror tails the archives it can say that a record has landed, so
	// the loop need not sit out the rest of its poll interval to notice. At the
	// default 30s poll that is the difference between throttling a burst while it
	// is happening and throttling it once it is over -- half a rate window either
	// way.
	//
	// The signal is coalesced and the early read is floored, so a busy pool costs
	// at most one extra read per floor rather than one per record. A nil channel
	// (watching off) blocks forever in the select, which disables this cleanly.
	arrivals := s.arrivalSignal()
	var earlyC <-chan time.Time
	if arrivals != nil {
		earlyTicker := time.NewTicker(earlyPollFloor)
		defer earlyTicker.Stop()
		earlyC = earlyTicker.C
	}
	pending := false

	go s.runSandboxValidation(ctx)

	// Advertise immediately on startup
	s.advertiseOnce()

	for {
		select {
		case <-ctx.Done():
			s.Println("pelican-man shutting down")
			if s.limitMgr != nil {
				releaseCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				s.limitMgr.releaseAll(releaseCtx)
				cancel()
			}
			return nil
		case <-pollTicker.C:
			pending = false
			s.pollOnce(ctx)
		case <-arrivals:
			// Noted, not acted on: the floor below decides when to read, so a
			// thousand records arriving in a second still cost one read.
			pending = true
		case <-earlyC:
			if pending {
				pending = false
				s.pollOnce(ctx)
			}
		case <-advTicker.C:
			s.advertiseOnce()
			// A reconfigure can change the lease, and the schedd can grant
			// less than requested.
			if iv := s.renewalInterval(); iv != renewEvery {
				renewEvery = iv
				renewTicker.Reset(iv)
				s.Printf("checking limit renewals every %s", iv)
			}
		case <-renewTicker.C:
			s.renewLimitLeases(ctx)
		}
	}
}

// startLimitRenewal returns the ticker driving lease renewal. The interval comes
// from the limit manager once it exists; before then -- the manager is built
// lazily, on the first advertise -- the configured lease is the best available
// answer and matches what the manager will choose.
func (s *Service) startLimitRenewal(ctx context.Context) *time.Ticker {
	interval := s.renewalInterval()
	lease := s.limitLease()
	if lease <= 0 {
		lease = defaultLimitLease
	}
	s.Printf("schedd limit lease %s, renewed after %s (checked every %s)", lease, lease*2/3, interval)
	return time.NewTicker(interval)
}

// renewalInterval is the limit manager's, which accounts for leases the
// schedd shortened; before the manager exists, the same for the configured
// lease.
func (s *Service) renewalInterval() time.Duration {
	if s.limitMgr != nil {
		return s.limitMgr.renewalInterval()
	}
	return renewalTick(s.limitLease())
}

// renewLimitLeases refreshes the lease on the limits already installed. It does
// not build the limit manager: until the first advertise cycle has run there is
// no policy to keep alive, and connecting to the schedd from here would only
// duplicate that work.
func (s *Service) renewLimitLeases(ctx context.Context) {
	if s.limitMgr == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	s.limitMgr.renewAll(ctx)
}

// runOnce executes a single poll/summary cycle in oneshot mode.
func (s *Service) runOnce(ctx context.Context) error {
	count := s.pollOnce(ctx)
	s.printFindings(count)

	s.saveState()

	if s.infoPath != "" {
		s.advertiseOnce()
	}
	return nil
}

// pollOnce fetches recent transfers and updates persisted state.
func (s *Service) pollOnce(ctx context.Context) int {
	if s.jobs != nil {
		if err := s.jobs.Sync(ctx); err != nil {
			s.Printf("job mirror sync error: %v", err)
		} else {
			s.persistJobMirror()
		}
	}

	lastEpoch, _ := s.state.Snapshot()
	cutoff := time.Now().Add(-s.statsWindow)
	records, newestEpoch, err := s.condor.FetchTransferEpochs(lastEpoch, cutoff)
	if err != nil {
		s.Printf("poll error: %v", err)
		return 0
	}

	jobRecords, newestJobEpoch, err := s.condor.FetchJobEpochs(s.state.LastJobEpochID(), cutoff)
	if err != nil {
		s.Printf("job epoch poll error: %v", err)
	}

	var dupTransfers, dupJobs int
	for _, rec := range records {
		// Fold each archive record in exactly once. The poll path guaranteed that
		// by advancing a cursor past every record it read; a record redelivered
		// for any other reason -- a resumed read, a source re-scanned after a
		// gap, and in time a watch stream, which is at-least-once by contract --
		// would otherwise be added to the counters a second time. Nothing
		// downstream can detect that: the totals simply read high, and the
		// control loop throttles on them.
		if !s.state.ApplyOnce(transferEpochRetention, state.TransferRecordID(rec.EpochID, rec.Kind, rec.Seq), rec.EndedAt) {
			dupTransfers++
			continue
		}
		if rec.User == "" {
			if u, ok := s.state.LookupUserForEpoch(rec.EpochID); ok {
				rec.User = u
			}
		}
		dir := state.Direction(rec.Direction)
		if dir != state.DirectionUpload && dir != state.DirectionDownload {
			dir = state.DirectionUpload
		}

		pt := s.buildProcessedTransfers(rec)

		key := state.SummaryKey{User: rec.User, Endpoint: rec.Endpoint, Site: rec.Site, Direction: dir}
		bucketKey := state.KeyString(key)
		var epochRefs []state.TransferEpochRef
		for _, tr := range pt {
			s.state.Update(key, tr.Success, tr.Bytes, tr.Duration, tr.EndedAt, tr.FederationPrefix)
			epochRefs = append(epochRefs, state.TransferEpochRef{
				Epoch:                tr.Epoch,
				EndedAt:              tr.EndedAt,
				DurationSec:          tr.Duration.Seconds(),
				WallClockDurationSec: tr.WallClockDuration.Seconds(),
				User:                 tr.User,
				JobRuntimeSec:        tr.JobRuntime.Seconds(),
				Source:               tr.Source,
				Destination:          tr.Destination,
			})
		}
		if len(epochRefs) > 0 {
			s.state.AppendEpochBuckets(transferEpochRetention, bucketKey, epochRefs)
		}

		if s.tracker != nil && len(pt) > 0 {
			s.tracker.Add(rec.User, pt)
			s.state.AppendRecent(s.statsWindow, rec.User, s.toHistoryEntries(pt))
		}
	}

	if len(jobRecords) > 0 {
		byUser := make(map[string][]stats.ProcessedTransfer)
		for _, jr := range jobRecords {
			// AppendJobEpoch itself is idempotent (it assigns into a map keyed by
			// epoch), but the runtime samples, the tracker and the recent-history
			// list below all accumulate, so the guard has to be here rather than
			// relying on that.
			if !s.state.ApplyOnce(jobEpochRetention, state.JobEpochRecordID(jr.EpochID), jr.EndedAt) {
				dupJobs++
				continue
			}
			s.state.AppendJobEpoch(jobEpochRetention, state.JobEpochSample{
				Epoch:                jr.EpochID,
				User:                 jr.User,
				Site:                 jr.Site,
				RuntimeSec:           jr.Runtime.Seconds(),
				ExecutionDurationSec: jr.ExecutionDuration.Seconds(),
				EndedAt:              jr.EndedAt,
			})

			if bucket, _, ok := s.state.LookupBucketForEpoch(jr.EpochID); ok && jr.Runtime > 0 {
				s.state.AppendBucketRuntime(jobEpochRetention, bucket, state.BucketRuntimeSample{
					Epoch:      jr.EpochID,
					RuntimeSec: jr.Runtime.Seconds(),
					EndedAt:    jr.EndedAt,
				})
			}

			if s.tracker == nil {
				continue
			}

			if !jr.Success || jr.Runtime <= 0 {
				continue
			}
			byUser[jr.User] = append(byUser[jr.User], stats.ProcessedTransfer{
				Epoch:      jr.EpochID,
				User:       jr.User,
				Site:       jr.Site,
				Bytes:      0,
				Duration:   jr.Runtime,
				JobRuntime: jr.Runtime,
				Success:    true,
				EndedAt:    jr.EndedAt,
			})
		}
		for user, trs := range byUser {
			s.tracker.Add(user, trs)
			s.state.AppendRecent(s.statsWindow, user, s.toHistoryEntries(trs))
		}
	}

	if dupTransfers > 0 || dupJobs > 0 {
		// Worth a line: duplicates are expected on a resumed or re-scanned read,
		// but a steady stream of them means something is redelivering records
		// that were already folded in, and silence would make the counters look
		// like they simply stopped moving.
		s.Printf("ingest: skipped %d transfer and %d job records already applied", dupTransfers, dupJobs)
	}

	if newestEpoch.After(lastEpoch) {
		s.state.SetLastEpoch(newestEpoch)
	}
	s.state.SetLastJobEpoch(newestJobEpoch)

	if !s.oneshoot {
		s.saveState()
	}

	return len(records)
}

func (s *Service) saveState() {
	if s.tracker != nil {
		grouped := make(map[string][]stats.ProcessedTransfer)
		for _, tr := range s.tracker.AllTransfers() {
			grouped[tr.User] = append(grouped[tr.User], tr)
		}
		if len(grouped) > 0 {
			s.state.ResetRecent()
			for user, trs := range grouped {
				s.state.AppendRecent(s.statsWindow, user, s.toHistoryEntries(trs))
			}
		}
	}

	store, desc := s.StateStore()
	if store == nil {
		// No store configured: nothing to save to, and saying so once per poll
		// would be noise. buildService always sets one.
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := store.Save(ctx, s.state); err != nil {
		s.Printf("state save error (%s): %v", desc, err)
	}
}

// SetStateStore installs the backend the poll loop saves to. desc names it for
// log lines. Safe to call while the loop is running, though nothing does.
func (s *Service) SetStateStore(st store.StateStore, desc string) {
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	s.stateStore, s.stateStoreDesc = st, desc
}

// StateStore returns the installed state backend and its description.
func (s *Service) StateStore() (store.StateStore, string) {
	s.ruleMu.RLock()
	defer s.ruleMu.RUnlock()
	return s.stateStore, s.stateStoreDesc
}

// persistJobMirror writes a JSON snapshot of the current job mirror for external inspection.
func (s *Service) persistJobMirror() {
	if s.jobMirrorPath == "" || s.jobs == nil {
		return
	}

	snapshot := s.jobs.Snapshot()

	type jobEntry struct {
		ClusterID           int64  `json:"cluster_id"`
		ProcID              int64  `json:"proc_id"`
		Owner               string `json:"owner"`
		JobStatus           int64  `json:"job_status"`
		GlobalJobID         string `json:"global_job_id"`
		Cmd                 string `json:"cmd,omitempty"`
		Args                string `json:"args,omitempty"`
		Iwd                 string `json:"iwd,omitempty"`
		TransferInput       string `json:"transfer_input,omitempty"`
		TransferOutput      string `json:"transfer_output,omitempty"`
		TransferInputRemaps string `json:"transfer_input_remaps,omitempty"`
		EnteredCurrentState int64  `json:"entered_current_state"`
	}

	entries := make([]jobEntry, 0, len(snapshot))
	for key, job := range snapshot {
		entries = append(entries, jobEntry{
			ClusterID:           key.ClusterID,
			ProcID:              key.ProcID,
			Owner:               job.Owner,
			JobStatus:           job.JobStatus,
			GlobalJobID:         job.GlobalJobID,
			Cmd:                 job.Cmd,
			Args:                job.Args,
			Iwd:                 job.Iwd,
			TransferInput:       job.TransferInput,
			TransferOutput:      job.TransferOutput,
			TransferInputRemaps: job.TransferInputRemaps,
			EnteredCurrentState: job.EnteredCurrentState,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].ClusterID == entries[j].ClusterID {
			return entries[i].ProcID < entries[j].ProcID
		}
		return entries[i].ClusterID < entries[j].ClusterID
	})

	payload := struct {
		Updated time.Time  `json:"updated"`
		Jobs    []jobEntry `json:"jobs"`
	}{
		Updated: time.Now(),
		Jobs:    entries,
	}

	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		s.Printf("job mirror marshal error: %v", err)
		return
	}

	if err := os.MkdirAll(filepath.Dir(s.jobMirrorPath), 0o755); err != nil {
		s.Printf("job mirror mkdir error: %v", err)
		return
	}

	tmpPath := s.jobMirrorPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		s.Printf("job mirror write error: %v", err)
		return
	}

	if err := os.Rename(tmpPath, s.jobMirrorPath); err != nil {
		_ = os.Remove(tmpPath)
		s.Printf("job mirror rename error: %v", err)
	}
}

// advertiseOnce prepares ClassAds from the aggregated summaries and sends them to the collector.
func (s *Service) advertiseOnce() {
	if s.oneshoot && s.infoPath == "" {
		return
	}

	s.updatePairControllers()
	s.updateLimitControllers()
	s.updateScheddLimits()
	s.checkSiteRules()

	ads := []map[string]any{s.buildManagerAd(time.Now())}
	ads = append(ads, s.buildSummaryAds()...)
	ads = append(ads, s.buildLimitAds()...)
	ads = append(ads, s.buildSandboxValidationAds()...)
	ads = append(ads, s.buildShadowHookAds()...)

	// The info file is written even with nothing to say. It is a local snapshot
	// of what the daemon currently believes, and "currently nothing" is an
	// answer -- whereas an absent file is ambiguous between no data yet, a
	// misconfigured path, and a daemon that never got this far. A freshly
	// installed AP sees exactly that case until the first transfers land.
	if s.infoPath != "" {
		if err := s.writeInfoAds(ads); err != nil {
			s.Printf("info file write error: %v", err)
		}
	}

	// Nothing to advertise is different: the collector wants ads, not silence.
	if len(ads) == 0 {
		return
	}

	if err := s.condor.AdvertiseClassAds(ads); err != nil {
		s.Printf("advertise error: %v", err)
	}
}

// updatePairControllers steps the per-pair AIMD controller and persists state.
func (s *Service) updatePairControllers() {
	if s.tracker == nil || s.state == nil {
		return
	}

	pairs := s.gatherPairs()
	if len(pairs) == 0 {
		return
	}

	now := time.Now()
	controller := control.NewPairController(s.controlCfg)

	for pair := range pairs {
		metrics := pairMetrics(s.controlCfg, s.state, s.tracker, pair.Source, pair.Destination)

		// Log control metrics before capacity update for debugging
		bandErrors := control.ClassifyBand(metrics.ErrorRate, s.controlCfg.ErrorGreenThreshold, s.controlCfg.ErrorYellowThreshold)
		bandCost := control.ClassifyBand(metrics.CostPct/100.0, s.controlCfg.CostGreenThresholdPercent/100.0, s.controlCfg.CostYellowThresholdPercent/100.0)
		s.Printf("pair control: %s -> %s | ErrorRate=%f (band=%v) CostPct=%f%% (band=%v)",
			pair.Source, pair.Destination, metrics.ErrorRate, bandErrors, metrics.CostPct, bandCost)

		prev := s.state.PairState(pair.Source, pair.Destination)
		next := controller.Step(now, prev, metrics)
		s.state.SetPairState(pair.Source, pair.Destination, next)
	}
}

// getNextSequence returns the next sequence number for an ad and increments it
func (s *Service) getNextSequence(adName string) int {
	seq := s.adSequence[adName]
	s.adSequence[adName] = seq + 1
	return seq
}

// updateLimitControllers steps the per-(user,site) AIMD controller and persists state.
func (s *Service) updateLimitControllers() {
	if s.tracker == nil || s.state == nil {
		return
	}

	pairs := s.gatherUserSitePairs()
	if len(pairs) == 0 {
		return
	}

	now := time.Now()
	controller := control.NewPairController(s.controlCfg)

	for pair := range pairs {
		metrics := limitMetrics(s.controlCfg, s.state, s.tracker, pair.User, pair.Site)
		prev := s.state.LimitState(pair.User, pair.Site)
		next := controller.Step(now, prev, metrics)
		s.state.SetLimitState(pair.User, pair.Site, next)
	}
}

// SetLimitLease sets how long an installed schedd limit survives without
// renewal. Zero keeps the default.
func (s *Service) SetLimitLease(d time.Duration) {
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	s.limitLeaseDuration = d
}

func (s *Service) limitLease() time.Duration {
	s.ruleMu.RLock()
	defer s.ruleMu.RUnlock()
	return s.limitLeaseDuration
}

// SetEnforcement selects what the service does with the limits it derives. It
// is safe to call while the poll loop is running (a reconfigure does).
func (s *Service) SetEnforcement(mode ratelimit.Mode) {
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	s.mode = mode
}

// SetRuleStore attaches the rate-rule store. Passing nil detaches it, leaving
// the service with in-memory dynamic rules only.
func (s *Service) SetRuleStore(rs store.RuleStore) {
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	s.rules = rs
}

// enforcement returns the current mode, defaulting to enforcing when unset so
// a Service built without SetEnforcement behaves as it always has.
func (s *Service) enforcement() ratelimit.Mode {
	s.ruleMu.RLock()
	defer s.ruleMu.RUnlock()
	if s.mode == "" {
		return ratelimit.ModeEnforcing
	}
	return s.mode
}

func (s *Service) ruleStore() store.RuleStore {
	s.ruleMu.RLock()
	defer s.ruleMu.RUnlock()
	return s.rules
}

// updateScheddLimits reconciles the schedd's startup limits with the rules that
// should be in force: the operator's persisted static policy, plus -- when
// enforcing -- a dynamic rule for every (user, site) pair the control loop has
// classified RED.
//
// The dynamic rules are written back to the store as well, so an operator can
// see what the controller concluded, and so a restart re-adopts those
// conclusions instead of starting from nothing.
func (s *Service) updateScheddLimits() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if s.limitMgr == nil {
		if err := s.ensureLimitManager(); err != nil {
			reason := shortReason(err)
			if reason != s.limitInitErr {
				s.logger.Errorf(htcondorlogging.DestinationGeneral,
					"cannot manage startup limits: %s; no limits are installed", reason)
			}
			s.limitInitErr = reason
			s.uninstalledStatic = nil
			for _, r := range s.enforcement().Installable(s.storedRules(ctx), time.Now()) {
				if r.Origin == ratelimit.OriginStatic {
					s.uninstalledStatic = append(s.uninstalledStatic, r)
				}
			}
			return
		}
		s.limitInitErr, s.uninstalledStatic = "", nil
	}

	if s.limitMgr == nil {
		return
	}

	mode := s.enforcement()
	rules := s.storedRules(ctx)
	if s.ruleStore() == nil {
		rules = append(rules, s.heldDynamic...)
	}
	dynamic := s.deriveDynamicRules()
	rules = s.retireDynamicRules(ctx, rules, dynamic, time.Now())

	// Dynamic rules replace whatever the store holds under the same name: the
	// controller's current conclusion is the authoritative one.
	byName := make(map[string]int, len(rules))
	for i, r := range rules {
		byName[r.Name] = i
	}
	for _, r := range dynamic {
		if i, ok := byName[r.Name]; ok {
			rules[i] = r
			continue
		}
		byName[r.Name] = len(rules)
		rules = append(rules, r)
	}

	s.persistDynamicRules(ctx, dynamic)
	s.heldDynamic = s.heldDynamic[:0]
	for _, r := range rules {
		if r.Origin == ratelimit.OriginDynamic {
			s.heldDynamic = append(s.heldDynamic, r)
		}
	}

	installable := mode.Installable(rules, time.Now())

	if lease := s.limitLease(); lease > 0 {
		s.limitMgr.setLease(lease)
	}
	if err := s.limitMgr.reconcile(ctx, installable); err != nil {
		s.Printf("limit update error: %v", err)
	}

	// Logged after reconcile, and reporting what the schedd holds rather than
	// only what was asked for. "installable=2" on its own is an intention: it
	// reads the same whether the limits are in force, were rejected, or match no
	// job in the queue. installed/allowed/skipped are the schedd's own counters,
	// so allowed=0 says the expressions are matching nothing -- the failure that
	// otherwise looks exactly like everything working.
	st := s.limitMgr.installedStats()
	s.Printf("rate rules: mode=%s stored+derived=%d installable=%d installed=%d allowed=%d skipped=%d ignored=%d",
		mode, len(rules), len(installable), st.Installed, st.Allowed, st.Skipped, st.Ignored)
}

// retireDynamicRules drops the dynamic rules among rules whose pair has left
// RED (is not in red) and whose limit has then gone limitExpirationInactivity
// without holding back a job, deleting them from the store. A short dip out
// of RED therefore keeps the limit, and its token bucket, in place, while a
// pair that recovered is no longer throttled. A rule for a RED pair under
// another name (from an older naming scheme) is retired at once.
func (s *Service) retireDynamicRules(ctx context.Context, rules, red []ratelimit.Rule, now time.Time) []ratelimit.Rule {
	redNames := make(map[string]bool, len(red))
	redPairs := make(map[UserSitePair]bool, len(red))
	for _, r := range red {
		redNames[r.Name] = true
		redPairs[UserSitePair{User: r.User, Site: r.Site}] = true
	}
	kept := rules[:0]
	for _, r := range rules {
		if r.Origin != ratelimit.OriginDynamic || redNames[r.Name] {
			kept = append(kept, r)
			continue
		}
		why := ""
		if redPairs[UserSitePair{User: r.User, Site: r.Site}] {
			why = "superseded by the rule for the same pair"
		} else {
			idleSince := r.UpdatedAt
			if s.limitMgr != nil {
				if hit, ok := s.limitMgr.lastHitOf(r.LimitName()); ok && hit.After(idleSince) {
					idleSince = hit
				}
			}
			if now.Sub(idleSince) >= limitExpirationInactivity {
				why = fmt.Sprintf("pair left RED and the limit has held back no job for %s", now.Sub(idleSince).Truncate(time.Second))
			}
		}
		if why == "" {
			kept = append(kept, r)
			continue
		}
		s.Printf("retiring dynamic rule %s: %s", r.Name, why)
		if rs := s.ruleStore(); rs != nil {
			if err := rs.DeleteRule(ctx, r.Name); err != nil {
				s.Printf("rate rule store delete error for %s: %v", r.Name, err)
			}
		}
	}
	return kept
}

// arrivalSignal is the mirror's record-arrival channel when it has one.
//
// Nil unless the client is a mirror with watching enabled, and a nil channel
// blocks forever in a select -- so the loop falls back to its poll interval with
// no special case, which is also what happens when the tail is not working.
func (s *Service) arrivalSignal() <-chan struct{} {
	type arriver interface{ Arrivals() <-chan struct{} }
	if a, ok := s.condor.(arriver); ok {
		return a.Arrivals()
	}
	return nil
}

// storedRules reads the persisted rule set. A store that is unreachable is
// logged and treated as empty rather than fatal: losing the operator's static
// policy for one cycle is bad, but wedging the poll loop is worse, and the
// rules already installed in the schedd stay in force until they lapse.
func (s *Service) storedRules(ctx context.Context) []ratelimit.Rule {
	rs := s.ruleStore()
	if rs == nil {
		return nil
	}
	rules, err := rs.ListRules(ctx)
	if err != nil {
		s.Printf("rate rule store read error (continuing with derived rules only): %v", err)
		return nil
	}
	return rules
}

// deriveDynamicRules turns the control loop's RED (user, site) pairs into
// rules. A pair that is not RED gets no rule, which is what eventually retires
// its limit.
func (s *Service) deriveDynamicRules() []ratelimit.Rule {
	windowMetrics := make(map[UserSitePair]outcomeMetrics)
	if s.tracker != nil {
		windowMetrics = aggregateLimitWindowMetrics(s, s.tracker.AllTransfers())
	}

	var rules []ratelimit.Rule
	for pair := range s.gatherUserSitePairs() {
		metrics := limitMetrics(s.controlCfg, s.state, s.tracker, pair.User, pair.Site)
		errorBand := control.ClassifyBand(metrics.ErrorRate, s.controlCfg.ErrorGreenThreshold, s.controlCfg.ErrorYellowThreshold)
		costBand := control.ClassifyBand(metrics.CostPct/100.0, s.controlCfg.CostGreenThresholdPercent/100.0, s.controlCfg.CostYellowThresholdPercent/100.0)
		if errorBand != control.BandRed && costBand != control.BandRed {
			continue
		}

		var sources []string
		if wm, ok := windowMetrics[pair]; ok {
			sources = wm.sources
		}
		rules = append(rules, s.limitMgr.dynamicRule(pair, s.state.LimitState(pair.User, pair.Site), s.controlCfg, sources))
	}
	return rules
}

// persistDynamicRules records the controller's current conclusions. Failures
// are logged, not fatal: the rules are still installed this cycle, they just
// will not survive a restart.
func (s *Service) persistDynamicRules(ctx context.Context, rules []ratelimit.Rule) {
	rs := s.ruleStore()
	if rs == nil {
		return
	}
	for _, r := range rules {
		if err := rs.PutRule(ctx, r); err != nil {
			s.Printf("rate rule store write error for %s: %v", r.Name, err)
		}
	}
}

// gatherUserSitePairs extracts unique user+site combinations from summaries
func (s *Service) gatherUserSitePairs() map[UserSitePair]struct{} {
	pairs := make(map[UserSitePair]struct{})

	_, buckets := s.state.Snapshot()
	for rawKey := range buckets {
		key := state.DecodeKey(rawKey)
		if key.User == "" || key.Site == "" {
			continue
		}
		pair := UserSitePair{User: key.User, Site: key.Site}
		pairs[pair] = struct{}{}
	}

	return pairs
}

// ensureLimitManager lazily initializes the schedd and limit manager
func (s *Service) ensureLimitManager() error {
	if s.schedd != nil {
		return nil
	}

	// Locate the schedd through the condor client, so this uses the configured
	// collector. Building a fresh collector from an empty address instead fails
	// with "no address specified in client configuration", which leaves limitMgr
	// nil and silently disables rate limiting altogether.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	schedd, err := s.condor.LocateSchedd(ctx)
	if err != nil {
		return fmt.Errorf("locate schedd: %w", err)
	}
	s.schedd = schedd

	// Get daemon name for limit tags - prefer scheddName from config, fall back to hostname
	daemonName := s.scheddName
	if daemonName == "" {
		// Try to get local name from HTCondor config
		if cfg, err := condorconfig.New(); err == nil {
			if localName, ok := cfg.Get("LOCAL_NAME"); ok && localName != "" {
				daemonName = localName
			}
		}
		// Fall back to OS hostname
		if daemonName == "" {
			if hostname, err := os.Hostname(); err == nil {
				daemonName = hostname
			} else {
				daemonName = "pelican-man"
			}
		}
	}

	s.limitMgr = newLimitManager(s.schedd, daemonName, s.siteAttribute, s.logger)
	if lease := s.limitLease(); lease > 0 {
		s.limitMgr.cfg.lease = lease
	}
	// "tag", not "daemon name": it is the label this daemon stamps on the limits
	// it installs, so it can find its own again. Calling it a daemon name next to
	// a schedd name read as a claim that the two were related, which had someone
	// looking for a bug in the schedd lookup that was not there -- while the
	// lookup did have a different bug, in which schedd it chose.
	s.Printf("managing startup limits on schedd %s (our limit tag: %s)", s.schedd.Name(), daemonName)

	return nil
}

// gatherPairs returns the union of pairs seen in the tracker window and any persisted pair states.
func (s *Service) gatherPairs() map[control.PairKey]struct{} {
	pairs := make(map[control.PairKey]struct{})

	if s.tracker != nil {
		for _, tr := range s.tracker.AllTransfers() {
			if tr.Source == "" || tr.Destination == "" {
				continue
			}
			pairs[control.PairKey{Source: tr.Source, Destination: tr.Destination}] = struct{}{}
		}
	}

	if s.state != nil {
		for _, key := range s.state.PairKeys() {
			if key.Source == "" || key.Destination == "" {
				continue
			}
			pairs[key] = struct{}{}
		}
	}

	return pairs
}

// buildSummaryAds converts the in-memory aggregates into ClassAds for advertising or inspection.
func (s *Service) buildSummaryAds() []map[string]any {
	_, buckets := s.state.Snapshot()
	ads := make([]map[string]any, 0, len(buckets))

	windowStart := time.Now().Add(-s.statsWindow)
	daemonStart := s.startTime

	windowMetrics := map[summaryWindowKey]outcomeMetrics{}
	if s.tracker != nil {
		windowMetrics = aggregateWindowMetrics(s.tracker.AllTransfers())
	}

	windowRates := map[summaryWindowKey]rateStats{}
	if s.tracker != nil {
		windowRates = aggregateWindowRates(s.tracker.AllTransfers())
	}

	for rawKey, stats := range buckets {
		key := state.DecodeKey(rawKey)
		summaryID := shortSummaryID(rawKey)

		federations := stats.Federations
		if len(federations) == 0 {
			federations = map[string]state.FederationStats{"": {
				Successes:          stats.Successes,
				Failures:           stats.Failures,
				SuccessBytes:       stats.SuccessBytes,
				FailureBytes:       stats.FailureBytes,
				SuccessDurationSec: stats.SuccessDurationSec,
				FailureDurationSec: stats.FailureDurationSec,
			}}
		}

		for prefix, fedStats := range federations {
			success := fedStats.Successes
			failure := fedStats.Failures
			total := success + failure
			rate := 0.0
			if total > 0 {
				rate = float64(success) / float64(total)
			}

			wk := summaryWindowKey{key: key, prefix: prefix}
			wm := windowMetrics[wk]
			windowRate := 1.0 // default to 100% success when no data
			if wm.success+wm.failure > 0 {
				windowRate = float64(wm.success) / float64(wm.success+wm.failure)
			}

			rateStats := windowRates[wk]
			stageSamples, stagePct := s.state.BucketStageInPercent(jobEpochRetention, rawKey)

			// Compute control loop band classifications
			// Default to green when no window data exists
			errorBand := control.BandGreen
			costBand := control.BandGreen
			if wm.success+wm.failure > 0 {
				errorRate := 1.0 - windowRate
				errorBand = control.ClassifyBand(errorRate, s.controlCfg.ErrorGreenThreshold, s.controlCfg.ErrorYellowThreshold)
				costBand = control.ClassifyBand(stagePct/100.0, s.controlCfg.CostGreenThresholdPercent/100.0, s.controlCfg.CostYellowThresholdPercent/100.0)
			}

			name := s.summaryAdName(key, summaryID, prefix)
			summaryVal := rawKey
			if prefix != "" {
				summaryVal = fmt.Sprintf("%s|federation=%s", rawKey, prefix)
			}
			ad := map[string]any{
				"Name":                 name,
				"MyType":               "PelicanSummary",
				"UpdateSequenceNumber": s.getNextSequence(name),
				"DaemonStartTime":      daemonStart.Unix(),
				"Summary":              summaryVal,
				"SummaryID":            summaryID,
				"ScheddName":           s.advertisedSchedd(),
				"User":                 key.User,
				"Endpoint":             key.Endpoint,
				"Site":                 key.Site,
				"Direction":            string(key.Direction),
				"LastHeardFrom":        stats.LastUpdated.Unix(),
				"StatsWindowSeconds":   int64(s.statsWindow.Seconds()),
				"StatsWindowStart":     windowStart.Unix(),
				// Window attempt metrics
				"WindowAttemptSuccessCount":       wm.success,
				"WindowAttemptFailureCount":       wm.failure,
				"WindowAttemptTotalCount":         wm.success + wm.failure,
				"WindowAttemptSuccessBytes":       wm.successBytes,
				"WindowAttemptFailureBytes":       wm.failureBytes,
				"WindowAttemptTotalBytes":         wm.successBytes + wm.failureBytes,
				"WindowAttemptSuccessDurationSec": wm.successDurationSec,
				"WindowAttemptFailureDurationSec": wm.failureDurationSec,
				"WindowAttemptTotalDurationSec":   wm.successDurationSec + wm.failureDurationSec,
				"WindowAttemptSuccessRate":        windowRate,
				"WindowRateAvgBytesPerSec":        rateStats.avg,
				"WindowRateMedianBytesPerSec":     rateStats.median,
				"WindowRateP10BytesPerSec":        rateStats.p10,
				"WindowRateP90BytesPerSec":        rateStats.p90,
				"WindowRateSamples":               rateStats.count,
				"StageInPercent":                  stagePct,
				"StageInSamples":                  stageSamples,
				"ControlErrorBand":                errorBand.String(),
				"ControlCostBand":                 costBand.String(),
				// Cumulative attempt totals since daemon start
				"TotalAttemptSuccessCount":       success,
				"TotalAttemptFailureCount":       failure,
				"TotalAttemptCount":              total,
				"TotalAttemptSuccessBytes":       stats.SuccessBytes,
				"TotalAttemptFailureBytes":       stats.FailureBytes,
				"TotalAttemptBytes":              stats.SuccessBytes + stats.FailureBytes,
				"TotalAttemptSuccessDurationSec": stats.SuccessDurationSec,
				"TotalAttemptFailureDurationSec": stats.FailureDurationSec,
				"TotalAttemptDurationSec":        stats.SuccessDurationSec + stats.FailureDurationSec,
				"TotalAttemptSuccessRate":        rate,
			}

			if prefix != "" {
				if key.Direction == state.DirectionDownload {
					ad["FederationSourcePrefix"] = prefix
				} else {
					ad["FederationDestinationPrefix"] = prefix
				}
			}

			ads = append(ads, ad)
		}
	}

	if s.tracker != nil {
		var validation map[string]sandboxcheck.URLState
		if checker := s.sandboxChecker(); checker != nil {
			validation = checker.URLStates()
		}
		details := s.tracker.SandboxDetails()
		for _, sb := range details {
			files := strings.Join(sb.Paths, ",")
			name := s.sandboxAdName(sb.Name)

			sandboxAd := map[string]any{
				"Name":                  name,
				"MyType":                "PelicanSandbox",
				"UpdateSequenceNumber":  s.getNextSequence(name),
				"DaemonStartTime":       daemonStart.Unix(),
				"ScheddName":            s.advertisedSchedd(),
				"SandboxName":           sb.Name,
				"SandboxSize":           sb.SizeBytes,
				"ObjectCount":           len(sb.Paths),
				"SandboxFiles":          files,
				"EpochSuccessCount":     sb.Successes,
				"EpochFailureCount":     sb.Failures,
				"EpochTotalCount":       sb.Successes + sb.Failures,
				"TotalFileSuccessCount": sb.Successes,
				"TotalFileFailureCount": sb.Failures,
				"TotalFileCount":        sb.Successes + sb.Failures,
				"StatsWindowSeconds":    int64(s.statsWindow.Seconds()),
				"StatsWindowStart":      windowStart.Unix(),
				"DaemonStart":           daemonStart.Unix(),
			}
			sandboxValidationAttrs(sandboxAd, sb.Paths, validation)
			ads = append(ads, sandboxAd)
		}
	}

	return ads
}

// buildLimitAds emits limit ads for each observed (user,site) pair.
func (s *Service) buildLimitAds() []map[string]any {
	pairs := s.gatherUserSitePairs()

	// Every limit installed in the schedd gets an ad, whether or not any
	// transfers have been observed for it.
	//
	// Pairs come from observed transfer buckets, which is right for the control
	// loop -- it reasons about traffic it has seen. It is wrong for the
	// operator's static rules: those are installed in the schedd the moment the
	// daemon starts, and a rule for a user who has not transferred anything yet
	// had no bucket, so no pair, so no ad. The limit was in force and invisible.
	//
	// A static rule also need not be (user, site)-shaped at all -- user=alice
	// with no site is the common case -- so its ad is keyed by the rule rather
	// than by a pair it may not have.
	staticAds := s.buildStaticLimitAds()

	if len(pairs) == 0 {
		return staticAds
	}

	ads := make([]map[string]any, 0, len(pairs))
	windowSeconds := int64(s.statsWindow.Seconds())
	now := time.Now()
	windowStart := time.Now().Add(-s.statsWindow)
	daemonStart := s.startTime

	// Compute window metrics from tracker
	windowMetrics := make(map[UserSitePair]outcomeMetrics)
	windowRates := make(map[UserSitePair]rateStats)
	if s.tracker != nil {
		windowMetrics = aggregateLimitWindowMetrics(s, s.tracker.AllTransfers())
		windowRates = aggregateLimitWindowRates(s.tracker.AllTransfers())
	}

	// Get cumulative stats from state buckets
	_, buckets := s.state.Snapshot()
	userSiteTotals := make(map[UserSitePair]state.SummaryStats)
	for rawKey, stats := range buckets {
		key := state.DecodeKey(rawKey)
		if key.User == "" || key.Site == "" {
			continue
		}
		pair := UserSitePair{User: key.User, Site: key.Site}
		agg := userSiteTotals[pair]
		agg.Successes += stats.Successes
		agg.Failures += stats.Failures
		agg.SuccessBytes += stats.SuccessBytes
		agg.FailureBytes += stats.FailureBytes
		agg.SuccessDurationSec += stats.SuccessDurationSec
		agg.FailureDurationSec += stats.FailureDurationSec
		if stats.LastUpdated.After(agg.LastUpdated) {
			agg.LastUpdated = stats.LastUpdated
		}
		userSiteTotals[pair] = agg
	}

	for pair := range pairs {
		metrics := limitMetrics(s.controlCfg, s.state, s.tracker, pair.User, pair.Site)

		// Get window metrics first
		wm := windowMetrics[pair]
		windowRate := 1.0 // default to 100% success when no data
		if wm.epochsWithSuccess+wm.epochsWithFailure > 0 {
			windowRate = float64(wm.epochsWithSuccess) / float64(wm.epochsWithSuccess+wm.epochsWithFailure)
		}
		rateStats := windowRates[pair]

		// Calculate stage-in percent from window metrics
		// StageInPercent = (WindowAvgTransferTimeSec / JobWindowAvgExecutionTimeSec) × 100
		// This shows transfer overhead as a percentage of job execution time
		stageInStats := state.StageInStats{}

		// Get historical epoch counts and execution time metrics from 24-hour window
		historicalStats := state.StageInStats{}
		if s.state != nil {
			historicalStats = s.state.UserSiteStageInPercent(jobEpochRetention, pair.User, pair.Site)
		}

		// Calculate cost metric: transfer window wall-clock time vs job window execution time
		if wm.epochsWithWallClockSuccess > 0 && historicalStats.ExecutionTimeCount > 0 {
			// Average stage-in time from transfer window (10 minutes) - WindowAvgTransferTimeSec
			avgWallClockDuration := wm.successWallClockSec / float64(wm.epochsWithWallClockSuccess)
			// Average execution time from job window (24 hours) - JobWindowAvgExecutionTimeSec
			avgExecutionDuration := historicalStats.TotalExecutionTimeSec / float64(historicalStats.ExecutionTimeCount)
			if avgExecutionDuration > 0 {
				// Stage-in % = (avg transfer wall-clock / avg execution time) × 100
				stageInStats.Percent = (avgWallClockDuration / avgExecutionDuration) * 100.0
				stageInStats.Samples = wm.epochsWithWallClockSuccess
			}
		}

		limitState := s.state.LimitState(pair.User, pair.Site)
		updated := limitState.LastUpdated
		if updated.IsZero() {
			updated = now
		}

		// Get total metrics
		totals := userSiteTotals[pair]
		totalSuccess := totals.Successes
		totalFailure := totals.Failures
		totalCount := totalSuccess + totalFailure
		totalRate := 0.0
		if totalCount > 0 {
			totalRate = float64(totalSuccess) / float64(totalCount)
		}

		// Compute total epoch metrics from state
		totalEpochs := s.state.CountEpochs(pair.User, pair.Site)

		// Compute control loop band classifications
		errorRate := 1.0 - windowRate
		errorBand := control.ClassifyBand(errorRate, s.controlCfg.ErrorGreenThreshold, s.controlCfg.ErrorYellowThreshold)
		costBand := control.ClassifyBand(stageInStats.Percent/100.0, s.controlCfg.CostGreenThresholdPercent/100.0, s.controlCfg.CostYellowThresholdPercent/100.0)

		// Compute window-based per-epoch averages (10-minute transfer window)
		windowAvgFilesPerEpoch := 0.0
		if wm.epochsWithSuccess > 0 && wm.successFiles > 0 {
			windowAvgFilesPerEpoch = float64(wm.successFiles) / float64(wm.epochsWithSuccess)
		}

		windowAvgBytesPerEpoch := 0.0
		if wm.epochsWithSuccess > 0 {
			windowAvgBytesPerEpoch = float64(wm.successBytes) / float64(wm.epochsWithSuccess)
		}

		windowAvgTransferTimeSec := 0.0
		if wm.epochsWithWallClockSuccess > 0 {
			windowAvgTransferTimeSec = wm.successWallClockSec / float64(wm.epochsWithWallClockSuccess)
		}

		// Compute average wall-clock duration per epoch
		avgWallClockSuccess := 0.0
		avgWallClockFailure := 0.0
		if wm.epochsWithWallClockSuccess > 0 {
			avgWallClockSuccess = wm.successWallClockSec / float64(wm.epochsWithWallClockSuccess)
		}
		if wm.epochsWithWallClockFailure > 0 {
			avgWallClockFailure = wm.failureWallClockSec / float64(wm.epochsWithWallClockFailure)
		}

		// Compute job window execution time average (24-hour window)
		jobWindowAvgExecutionTimeSec := 0.0
		if historicalStats.ExecutionTimeCount > 0 {
			jobWindowAvgExecutionTimeSec = historicalStats.TotalExecutionTimeSec / float64(historicalStats.ExecutionTimeCount)
		}

		ad := map[string]any{
			"Name":                  s.limitAdName(pair.User, pair.Site),
			"MyType":                "PelicanLimit",
			"UpdateSequenceNumber":  s.getNextSequence(s.limitAdName(pair.User, pair.Site)),
			"DaemonStartTime":       daemonStart.Unix(),
			"ScheddName":            s.advertisedSchedd(),
			"User":                  pair.User,
			"Site":                  pair.Site,
			"LastHeardFrom":         updated.Unix(),
			"StatsWindowSeconds":    windowSeconds,
			"StatsWindowStart":      windowStart.Unix(),
			"JobEpochWindowSeconds": int64(jobEpochRetention.Seconds()),
			// Window-scoped counters
			"WindowEpochSuccessCount":           wm.epochsWithSuccess,
			"WindowEpochFailureCount":           wm.epochsWithFailure,
			"WindowEpochTotalCount":             wm.epochsWithSuccess + wm.epochsWithFailure,
			"WindowEpochSuccessBytes":           wm.successBytes,
			"WindowEpochFailureBytes":           wm.failureBytes,
			"WindowEpochTotalBytes":             wm.successBytes + wm.failureBytes,
			"WindowFileSuccessDurationSec":      wm.successDurationAllAttempts,
			"WindowFileFailureDurationSec":      wm.failureDurationAllAttempts,
			"WindowFileTotalDurationSec":        wm.successDurationAllAttempts + wm.failureDurationAllAttempts,
			"WindowEpochSuccessWallClockSec":    wm.successWallClockSec,
			"WindowEpochFailureWallClockSec":    wm.failureWallClockSec,
			"WindowEpochTotalWallClockSec":      wm.successWallClockSec + wm.failureWallClockSec,
			"WindowEpochAvgWallClockSuccessSec": avgWallClockSuccess,
			"WindowEpochAvgWallClockFailureSec": avgWallClockFailure,
			"WindowSuccessRate":                 windowRate,
			"WindowRateAvgBytesPerSec":          rateStats.avg,
			"WindowRateMedianBytesPerSec":       rateStats.median,
			"WindowRateP10BytesPerSec":          rateStats.p10,
			"WindowRateP90BytesPerSec":          rateStats.p90,
			"WindowEpochSuccessFiles":           wm.successFiles,
			"WindowEpochFailureFiles":           wm.failureFiles,
			"WindowEpochTotalFiles":             wm.successFiles + wm.failureFiles,
			// Cumulative totals since daemon start
			"TotalFileSuccessCount":         totalSuccess,
			"TotalFileFailureCount":         totalFailure,
			"TotalFileCount":                totalCount,
			"TotalFileSuccessBytes":         totals.SuccessBytes,
			"TotalFileFailureBytes":         totals.FailureBytes,
			"TotalFileBytes":                totals.SuccessBytes + totals.FailureBytes,
			"TotalFileSuccessDurationSec":   totals.SuccessDurationSec,
			"TotalFileFailureDurationSec":   totals.FailureDurationSec,
			"TotalFileDurationSec":          totals.SuccessDurationSec + totals.FailureDurationSec,
			"TotalFileSuccessRate":          totalRate,
			"TotalEpochSuccessCount":        totalEpochs.SuccessCount,
			"TotalEpochFailureCount":        totalEpochs.FailureCount,
			"TotalEpochCount":               totalEpochs.TotalCount,
			"TotalEpochSuccessWallClockSec": totalEpochs.SuccessWallClockSec,
			"TotalEpochFailureWallClockSec": totalEpochs.FailureWallClockSec,
			"TotalEpochWallClockSec":        totalEpochs.SuccessWallClockSec + totalEpochs.FailureWallClockSec,
			// Window-based per-epoch averages (10-minute transfer window)
			"WindowAvgFilesPerEpoch":   windowAvgFilesPerEpoch,
			"WindowAvgBytesPerEpoch":   windowAvgBytesPerEpoch,
			"WindowAvgTransferTimeSec": windowAvgTransferTimeSec,
			// Job window per-epoch averages (24-hour window)
			"JobWindowAvgExecutionTimeSec": jobWindowAvgExecutionTimeSec,
			// Control loop metrics
			"CapacityGBPerMin": limitState.CapacityGBPerMin,
			"ErrorRate":        errorRate,
			"StageInPercent":   stageInStats.Percent,
			// Historical epoch counts (24-hour window for context)
			"JobWindowJobEpochs":              historicalStats.JobEpochs,
			"JobWindowTransferEpochs":         historicalStats.TransferEpochs,
			"JobWindowEpochsWithBoth":         historicalStats.EpochsWithBoth,
			"JobWindowActivationCount":        historicalStats.ActivationTimeCount,
			"JobWindowTotalActivationTimeSec": historicalStats.TotalActivationTimeSec,
			"JobWindowExecutionCount":         historicalStats.ExecutionTimeCount,
			"JobWindowTotalExecutionTimeSec":  historicalStats.TotalExecutionTimeSec,
			"JobCostGB":                       metrics.JobCostGB,
			"ControlErrorBand":                errorBand.String(),
			"ControlCostBand":                 costBand.String(),
		}

		// Calculate target jobs per minute from capacity and job cost
		targetJobsPerMin := 0.0
		if metrics.JobCostGB > 0 {
			targetJobsPerMin = limitState.CapacityGBPerMin / metrics.JobCostGB
		}
		ad["TargetJobsPerMin"] = targetJobsPerMin

		// Calculate measured input sandbox transfer rate (sandboxes per minute) from transfer window
		measuredJobsPerMin := 0.0
		if wm.uniqueInputSandboxes > 0 && windowSeconds > 0 {
			// wm is from the transfer window (typically 10 minutes), convert to per-minute rate
			windowMinutes := float64(windowSeconds) / 60.0
			measuredJobsPerMin = float64(wm.uniqueInputSandboxes) / windowMinutes
		}
		ad["MeasuredJobsPerMin"] = measuredJobsPerMin

		// Add rate limit information if limit manager is available
		if s.limitMgr != nil {
			rateCount, rateWindow, active := s.limitMgr.getLimitInfo(pair)
			ad["ControlRateLimit"] = rateCount
			ad["ControlRateWindow"] = rateWindow
			ad["ControlLimitActive"] = active

			// Add limit UUID if available
			if uuid, exists := s.limitMgr.getLimitUUID(pair); exists {
				ad["ControlLimitUUID"] = uuid
			}

			// Add limit statistics if available
			hitCount, jobsSkipped, jobsAllowed, lastHit, exists := s.limitMgr.getLimitStats(pair)
			if exists {
				ad["ControlLimitHitCount"] = hitCount
				ad["ControlLimitJobsSkipped"] = jobsSkipped
				// Published alongside the skip count because zero skips alone is
				// ambiguous: it means either "never needed to throttle" or "never
				// matched a job", and only this attribute separates them.
				ad["ControlLimitJobsAllowed"] = jobsAllowed
				if !lastHit.IsZero() {
					ad["ControlLimitLastHit"] = lastHit.Unix()
				}
			}
		}

		if s.siteAttrWarning != "" {
			ad["SiteAttributeWarning"] = s.siteAttrWarning
		}
		ads = append(ads, ad)
	}

	ads = append(ads, staticAds...)

	return ads
}

// outcomeMetrics captures aggregate results for a summary key over the stats window.
type outcomeMetrics struct {
	success                    int
	failure                    int
	successBytes               int64
	failureBytes               int64
	successDurationSec         float64
	failureDurationSec         float64
	successWallClockSec        float64 // wall-clock transfer time (accounts for parallelism)
	failureWallClockSec        float64
	successDurationAllAttempts float64 // sum of durations across all attempts (for PelicanLimit)
	failureDurationAllAttempts float64
	successFiles               int // count of successful file transfers
	failureFiles               int // count of failed file transfers
	epochsWithWallClockSuccess int // count of epochs with wall-clock data (for averaging)
	epochsWithWallClockFailure int
	epochsWithSuccess          int      // count of unique epochs with successful transfers
	epochsWithFailure          int      // count of unique epochs with failed transfers
	uniqueInputSandboxes       int      // count of unique input sandboxes (download direction)
	sources                    []string // unique federation prefixes (sources) for this pair
}

type rateStats struct {
	avg    float64
	median float64
	p10    float64
	p90    float64
	count  int
}

type summaryWindowKey struct {
	key    state.SummaryKey
	prefix string
}

func addOutcome(metrics map[summaryWindowKey]outcomeMetrics, key summaryWindowKey, tr stats.ProcessedTransfer) {
	m := metrics[key]
	if tr.Success {
		m.success++
		m.successBytes += tr.Bytes
		m.successDurationSec += tr.Duration.Seconds()
		if tr.Bytes > 0 { // Only count actual file transfers, not job-only entries
			m.successFiles++
		}
	} else {
		m.failure++
		m.failureBytes += tr.Bytes
		m.failureDurationSec += tr.Duration.Seconds()
		if tr.Bytes > 0 {
			m.failureFiles++
		}
	}
	metrics[key] = m
}

// aggregateWindowMetrics groups transfers by summary key and federation prefix for window reporting.
func aggregateWindowMetrics(transfers []stats.ProcessedTransfer) map[summaryWindowKey]outcomeMetrics {
	metrics := make(map[summaryWindowKey]outcomeMetrics)
	for _, tr := range transfers {
		key := state.SummaryKey{User: tr.User, Endpoint: tr.Endpoint, Site: tr.Site, Direction: tr.Direction}
		baseKey := summaryWindowKey{key: key}
		addOutcome(metrics, baseKey, tr)
		if tr.FederationPrefix != "" {
			fedKey := summaryWindowKey{key: key, prefix: tr.FederationPrefix}
			addOutcome(metrics, fedKey, tr)
		}
	}
	return metrics
}

func aggregateWindowRates(transfers []stats.ProcessedTransfer) map[summaryWindowKey]rateStats {
	byKey := make(map[summaryWindowKey][]float64)
	for _, tr := range transfers {
		if !tr.Success {
			continue
		}
		if tr.Duration <= 0 || tr.Bytes <= 0 {
			continue
		}
		rate := float64(tr.Bytes) / tr.Duration.Seconds()
		key := summaryWindowKey{key: state.SummaryKey{User: tr.User, Endpoint: tr.Endpoint, Site: tr.Site, Direction: tr.Direction}}
		byKey[key] = append(byKey[key], rate)
		if tr.FederationPrefix != "" {
			fkey := summaryWindowKey{key: key.key, prefix: tr.FederationPrefix}
			byKey[fkey] = append(byKey[fkey], rate)
		}
	}

	out := make(map[summaryWindowKey]rateStats, len(byKey))
	for k, vals := range byKey {
		if len(vals) == 0 {
			continue
		}
		sort.Float64s(vals)
		sum := 0.0
		for _, v := range vals {
			sum += v
		}
		out[k] = rateStats{
			avg:    sum / float64(len(vals)),
			median: quantile(vals, 0.5),
			p10:    quantile(vals, 0.10),
			p90:    quantile(vals, 0.90),
			count:  len(vals),
		}
	}
	return out
}

// aggregateLimitWindowMetrics groups transfers by user+site pair for window reporting.
func aggregateLimitWindowMetrics(s *Service, transfers []stats.ProcessedTransfer) map[UserSitePair]outcomeMetrics {
	metrics := make(map[UserSitePair]outcomeMetrics)
	// Track unique sources per user+site pair
	sourceSets := make(map[UserSitePair]map[string]bool)
	// Track wall-clock time span per (epoch, user+site) combination
	epochWallClock := make(map[string]struct {
		earliestStart time.Time
		latestEnd     time.Time
		success       bool
		pair          UserSitePair
	})
	// Track files per (epoch, user+site) to avoid counting retries as separate files
	epochFiles := make(map[string]struct {
		successFiles int
		failureFiles int
		pair         UserSitePair
	})
	// Track unique input sandboxes per (user+site) pair
	inputSandboxes := make(map[UserSitePair]map[string]bool)

	for _, tr := range transfers {
		if tr.User == "" || tr.Site == "" {
			continue
		}
		pair := UserSitePair{User: tr.User, Site: tr.Site}
		m := metrics[pair]

		// Track per-attempt metrics (counts all attempts including retries)
		if tr.Success {
			m.success++
			// For PelicanLimit: sum duration across all successful attempts
			m.successDurationAllAttempts += tr.Duration.Seconds()
		} else {
			m.failure++
			// For PelicanLimit: sum duration across all failed attempts
			m.failureDurationAllAttempts += tr.Duration.Seconds()
		}

		// Track per-file metrics
		if tr.Success {
			m.successBytes += tr.Bytes
			m.successDurationSec += tr.Duration.Seconds()
		} else {
			m.failureBytes += tr.Bytes
			m.failureDurationSec += tr.Duration.Seconds()
		}

		// Log outliers: 0 bytes but >3 minutes transfer time (should have timed out)
		if tr.Bytes == 0 && tr.Duration.Seconds() > 180 {
			s.logOutlier(tr)
		}

		// Track unique input sandboxes (download direction)
		if tr.Direction == state.DirectionDownload && tr.SandboxName != "" {
			if inputSandboxes[pair] == nil {
				inputSandboxes[pair] = make(map[string]bool)
			}
			inputSandboxes[pair][tr.SandboxName] = true
		}

		// Track epoch time span (earliest start to latest end) per (epoch, user+site)
		epochKey := fmt.Sprintf("%s-%s-%d-%d-%d", pair.User, pair.Site, tr.Epoch.ClusterID, tr.Epoch.ProcID, tr.Epoch.RunInstanceID)
		if !tr.EndedAt.IsZero() {
			if existing, ok := epochWallClock[epochKey]; !ok {
				// First transfer for this epoch
				startTime := tr.EndedAt.Add(-tr.Duration)
				epochWallClock[epochKey] = struct {
					earliestStart time.Time
					latestEnd     time.Time
					success       bool
					pair          UserSitePair
				}{earliestStart: startTime, latestEnd: tr.EndedAt, success: tr.Success, pair: pair}
			} else {
				// Update with new start/end times
				startTime := tr.EndedAt.Add(-tr.Duration)
				if startTime.Before(existing.earliestStart) {
					existing.earliestStart = startTime
				}
				if tr.EndedAt.After(existing.latestEnd) {
					existing.latestEnd = tr.EndedAt
				}
				// Epoch is successful if any transfer succeeded (or keep existing success status)
				if tr.Success || existing.success {
					existing.success = true
				}
				epochWallClock[epochKey] = existing
			}
		}

		// Track unique files per epoch
		ef := epochFiles[epochKey]
		ef.pair = pair
		if tr.Success {
			ef.successFiles++
		} else {
			ef.failureFiles++
		}
		epochFiles[epochKey] = ef

		// Track unique sources (federation prefixes)
		if tr.FederationPrefix != "" && tr.Direction == state.DirectionDownload {
			if sourceSets[pair] == nil {
				sourceSets[pair] = make(map[string]bool)
			}
			sourceSets[pair][tr.FederationPrefix] = true
		}

		metrics[pair] = m
	}

	// Add wall-clock time spans per epoch to the metrics
	// Only include epochs that have completed file transfers (present in epochFiles)
	for epochKey, wc := range epochWallClock {
		// Skip epochs without completed file transfers
		if _, hasFiles := epochFiles[epochKey]; !hasFiles {
			continue
		}
		m := metrics[wc.pair]
		if !wc.earliestStart.IsZero() && !wc.latestEnd.IsZero() {
			spanDuration := wc.latestEnd.Sub(wc.earliestStart).Seconds()
			if wc.success {
				m.successWallClockSec += spanDuration
				m.epochsWithWallClockSuccess++
			} else {
				m.failureWallClockSec += spanDuration
				m.epochsWithWallClockFailure++
			}
		}
		metrics[wc.pair] = m
	}

	// Add per-epoch file counts to the metrics
	for _, ef := range epochFiles {
		m := metrics[ef.pair]
		m.successFiles += ef.successFiles
		m.failureFiles += ef.failureFiles
		// Count epochs with at least one successful file
		if ef.successFiles > 0 {
			m.epochsWithSuccess++
		}
		// Count epochs with at least one failed file
		if ef.failureFiles > 0 {
			m.epochsWithFailure++
		}
		metrics[ef.pair] = m
	}

	// Add unique input sandbox counts to metrics
	for pair, sandboxSet := range inputSandboxes {
		m := metrics[pair]
		m.uniqueInputSandboxes = len(sandboxSet)
		metrics[pair] = m
	}

	return metrics
}

// aggregateLimitWindowRates computes rate statistics for user+site pairs.
func aggregateLimitWindowRates(transfers []stats.ProcessedTransfer) map[UserSitePair]rateStats {
	byKey := make(map[UserSitePair][]float64)
	for _, tr := range transfers {
		if tr.User == "" || tr.Site == "" {
			continue
		}
		if !tr.Success {
			continue
		}
		if tr.Duration <= 0 || tr.Bytes <= 0 {
			continue
		}
		rate := float64(tr.Bytes) / tr.Duration.Seconds()
		pair := UserSitePair{User: tr.User, Site: tr.Site}
		byKey[pair] = append(byKey[pair], rate)
	}

	out := make(map[UserSitePair]rateStats, len(byKey))
	for k, vals := range byKey {
		if len(vals) == 0 {
			continue
		}
		sort.Float64s(vals)
		sum := 0.0
		for _, v := range vals {
			sum += v
		}
		out[k] = rateStats{
			avg:    sum / float64(len(vals)),
			median: quantile(vals, 0.5),
			p10:    quantile(vals, 0.10),
			p90:    quantile(vals, 0.90),
			count:  len(vals),
		}
	}
	return out
}

// quantile returns the value at the given quantile in a sorted slice (0<=q<=1).
func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := q * float64(len(sorted)-1)
	i := int(idx)
	frac := idx - float64(i)
	if i+1 >= len(sorted) {
		return sorted[i]
	}
	return sorted[i] + frac*(sorted[i+1]-sorted[i])
}

// federationPrefix builds a federation-aware prefix including scheme and namespace (e.g., osdf:///ospool/ap40).
func federationPrefix(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}

	pathPrefix := stats.GuessPrefix(rawURL)
	if pathPrefix == "" {
		pathPrefix = u.Path
	}
	if pathPrefix != "" && !strings.HasPrefix(pathPrefix, "/") {
		pathPrefix = "/" + pathPrefix
	}

	if u.Scheme == "" {
		return pathPrefix
	}

	host := u.Host
	return fmt.Sprintf("%s://%s%s", u.Scheme, host, pathPrefix)
}

// normalizeSandboxObject mirrors the normalization used for sandbox hashing and preserves scheme/host for federation disambiguation.
func normalizeSandboxObject(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	u.RawQuery = ""
	u.Fragment = ""
	cleanPath := path.Clean("/" + strings.TrimPrefix(u.Path, "/"))

	if u.Scheme != "" && u.Host != "" {
		return fmt.Sprintf("%s://%s%s", u.Scheme, u.Host, cleanPath)
	}
	if u.Host != "" {
		return u.Host + cleanPath
	}
	return cleanPath
}

// summarizeVirtual picks a representative virtual source or destination for a bucket based on processed transfers.
func summarizeVirtual(dir state.Direction, transfers []stats.ProcessedTransfer) (string, string) {
	if len(transfers) == 0 {
		return "", ""
	}

	first := transfers[0]
	switch dir {
	case state.DirectionDownload:
		return first.Source, ""
	case state.DirectionUpload:
		return "", first.Destination
	default:
		return first.Source, first.Destination
	}
}

// writeInfoAds serializes the ads to a file for monitoring and debugging.
func (s *Service) writeInfoAds(ads []map[string]any) error {
	data, err := json.MarshalIndent(ads, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal ads: %w", err)
	}

	if dir := filepath.Dir(s.infoPath); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("ensure info directory: %w", err)
		}
	}

	if err := os.WriteFile(s.infoPath, data, 0o644); err != nil {
		return fmt.Errorf("write ads: %w", err)
	}

	s.Printf("wrote %d ads to %s", len(ads), s.infoPath)
	return nil
}

func (s *Service) summaryAdName(key state.SummaryKey, id, federationPrefix string) string {
	schedd := sanitizeLabel(s.advertisedSchedd())
	site := sanitizeLabel(key.Site)
	endpoint := sanitizeLabel(key.Endpoint)
	user := sanitizeLabel(key.User)
	dir := sanitizeLabel(string(key.Direction))
	name := fmt.Sprintf("%s_%s_%s_%s_%s", schedd, site, endpoint, user, dir)
	if federationPrefix != "" {
		fedLabel := sanitizeLabel(federationPrefix)
		hash := shortSummaryID(federationPrefix)
		name = fmt.Sprintf("%s_fed_%s_%s", name, fedLabel, hash)
	}
	if id != "" {
		name = fmt.Sprintf("%s_%s", name, id)
	}
	return name
}

// shortSummaryID hashes the raw summary key to a short identifier that can be embedded in the ad name.
func shortSummaryID(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:4])
}

// sandboxAdName emits a predictable name for the sandbox ad.
func (s *Service) sandboxAdName(sandbox string) string {
	schedd := sanitizeLabel(s.advertisedSchedd())
	if schedd == "" {
		schedd = "unknown"
	}
	return fmt.Sprintf("%s_sandbox_%s", schedd, sanitizeLabel(sandbox))
}

// pairAdName returns a stable ad name for a (source,destination) pair.
func (s *Service) pairAdName(source, destination string) string {
	schedd := sanitizeLabel(s.advertisedSchedd())
	if schedd == "" {
		schedd = "unknown"
	}
	return fmt.Sprintf("%s_pair_%s_%s", schedd, sanitizeLabel(source), sanitizeLabel(destination))
}

// limitAdName returns a stable ad name for a (user,site) limit.
func (s *Service) limitAdName(user, site string) string {
	schedd := sanitizeLabel(s.advertisedSchedd())
	if schedd == "" {
		schedd = "unknown"
	}
	return fmt.Sprintf("%s_limit_%s_%s", schedd, sanitizeLabel(user), sanitizeLabel(site))
}

// sanitizeLabel ensures ClassAd names avoid problematic characters and remain reasonably short.
func sanitizeLabel(part string) string {
	part = strings.TrimSpace(part)
	if part == "" {
		return "unknown"
	}

	part = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r
		case r >= 'A' && r <= 'Z':
			return r
		case r >= '0' && r <= '9':
			return r
		case r == '-' || r == '_':
			return r
		default:
			return '_'
		}
	}, part)

	if len(part) > 40 {
		part = part[:40]
	}

	return part
}

// printFindings renders a concise summary for oneshot mode.
func (s *Service) printFindings(processed int) {
	lastEpoch, buckets := s.state.Snapshot()
	recent := s.state.SnapshotRecent()

	s.Printf("oneshot summary: processed=%d buckets=%d users_with_recent=%d last_epoch=%s", processed, len(buckets), len(recent), lastEpoch)
	for rawKey, stats := range buckets {
		s.Printf("bucket %s success=%d failure=%d updated=%s", rawKey, stats.Successes, stats.Failures, stats.LastUpdated.Format(time.RFC3339))
	}

	if s.tracker != nil {
		tops := s.tracker.TopSandboxes(10)
		if len(tops) > 0 {
			s.Printf("top sandboxes (count,size):")
			for _, sb := range tops {
				s.Printf("  %s count=%d size=%d", sb.Name, sb.Count, sb.SizeBytes)
			}
		}
	}

	for user, entries := range recent {
		if len(entries) == 0 {
			continue
		}
		limit := len(entries)
		if limit > 5 {
			limit = 5
		}
		s.Printf("recent transfers user=%s showing=%d/%d", user, limit, len(entries))
		for i := 0; i < limit; i++ {
			e := entries[len(entries)-limit+i]
			dir := e.Direction
			if dir == "" {
				dir = "unknown"
			}
			s.Printf("  dir=%s %s -> %s bytes=%d success=%t cached=%t ended=%s sandbox=%s size=%d", dir, e.Source, e.Destination, e.Bytes, e.Success, e.Cached, e.EndedAt.Format(time.RFC3339), e.SandboxName, e.SandboxSize)
		}
	}
}

// buildProcessedTransfers converts a transfer record into per-file processed transfers with source/dest inference.
func (s *Service) buildProcessedTransfers(rec condor.TransferRecord) []stats.ProcessedTransfer {
	if len(rec.Files) == 0 {
		return nil
	}

	var out []stats.ProcessedTransfer
	for _, f := range rec.Files {
		resolveNamespace := func() string {
			if s.director != nil {
				if virt, err := s.director.ResolveVirtualSource(f.URL); err == nil && virt != "" {
					s.Printf("director: resolved namespace for url=%s namespace=%s", f.URL, virt)
					return virt
				} else if err != nil {
					s.Printf("director: resolve failed url=%s err=%v", f.URL, err)
				}
			}
			if prefix := stats.GuessPrefix(f.URL); prefix != "" {
				return prefix
			}
			return f.LastEndpoint
		}

		fedPrefix := federationPrefix(f.URL)
		normObj := normalizeSandboxObject(f.URL)

		// Create one ProcessedTransfer per attempt
		for attemptIdx, attempt := range f.Attempts {
			source := ""
			destination := ""

			switch state.Direction(rec.Direction) {
			case state.DirectionDownload:
				destination = rec.Site
				if attempt.Cached {
					source = attempt.Endpoint
				} else {
					source = resolveNamespace()
				}
			case state.DirectionUpload:
				source = rec.Site
				destination = resolveNamespace()
			default:
				source = resolveNamespace()
				destination = rec.Site
			}

			if source == "" {
				source = attempt.Endpoint
			}
			if destination == "" {
				destination = attempt.Endpoint
			}

			duration := time.Duration(attempt.DurationSec * float64(time.Second))
			if duration < 0 {
				duration = 0
			}

			// Success is true only for the final attempt if the file succeeded
			attemptSuccess := (attemptIdx == len(f.Attempts)-1) && f.Success

			out = append(out, stats.ProcessedTransfer{
				Epoch:             rec.EpochID,
				User:              rec.User,
				Endpoint:          attempt.Endpoint,
				Site:              rec.Site,
				Source:            source,
				Destination:       destination,
				Direction:         state.Direction(rec.Direction),
				FederationPrefix:  fedPrefix,
				SandboxObject:     normObj,
				Bytes:             attempt.Bytes,
				Duration:          duration,
				WallClockDuration: rec.WallClockDuration,
				JobRuntime:        rec.JobRuntime,
				Success:           attemptSuccess && rec.Success,
				EndedAt:           f.End,
				Cached:            attempt.Cached,
				SandboxName:       rec.SandboxName,
				SandboxSize:       rec.SandboxSize,
			})
		}
	}
	return out
}

// logOutlier logs suspicious transfers to the outliers file.
func (s *Service) logOutlier(tr stats.ProcessedTransfer) {
	if s.outlierFile == nil {
		return
	}

	outlier := map[string]interface{}{
		"timestamp":         time.Now().Format(time.RFC3339),
		"cluster_id":        tr.Epoch.ClusterID,
		"proc_id":           tr.Epoch.ProcID,
		"run_instance_id":   tr.Epoch.RunInstanceID,
		"user":              tr.User,
		"site":              tr.Site,
		"endpoint":          tr.Endpoint,
		"direction":         string(tr.Direction),
		"bytes":             tr.Bytes,
		"duration_sec":      tr.Duration.Seconds(),
		"success":           tr.Success,
		"sandbox_name":      tr.SandboxName,
		"sandbox_object":    tr.SandboxObject,
		"ended_at":          tr.EndedAt.Format(time.RFC3339),
		"federation_prefix": tr.FederationPrefix,
		"cached":            tr.Cached,
		"source":            tr.Source,
		"destination":       tr.Destination,
	}

	data, err := json.Marshal(outlier)
	if err != nil {
		s.Printf("error marshaling outlier: %v", err)
		return
	}

	if _, err := s.outlierFile.Write(append(data, '\n')); err != nil {
		s.Printf("error writing outlier: %v", err)
	}
}

// Close releases resources held by the service.
func (s *Service) Close() error {
	if s.outlierFile != nil {
		return s.outlierFile.Close()
	}
	return nil
}

func (s *Service) toHistoryEntries(transfers []stats.ProcessedTransfer) []state.TransferHistoryEntry {
	out := make([]state.TransferHistoryEntry, 0, len(transfers))
	for _, tr := range transfers {
		out = append(out, state.TransferHistoryEntry{
			Epoch:            tr.Epoch,
			User:             tr.User,
			Endpoint:         tr.Endpoint,
			Site:             tr.Site,
			Source:           tr.Source,
			Destination:      tr.Destination,
			Direction:        string(tr.Direction),
			Bytes:            tr.Bytes,
			DurationSeconds:  tr.Duration.Seconds(),
			Success:          tr.Success,
			EndedAt:          tr.EndedAt,
			Cached:           tr.Cached,
			SandboxName:      tr.SandboxName,
			SandboxSize:      tr.SandboxSize,
			FederationPrefix: tr.FederationPrefix,
			SandboxObject:    tr.SandboxObject,
			JobRuntimeSec:    tr.JobRuntime.Seconds(),
		})
	}
	return out
}

// buildStaticLimitAds publishes one PelicanLimit ad per static rule that
// should be installed, whether or not the schedd accepted it.
//
// These carry Origin = "static" and are named after the rule, so a reader can
// tell the operator's own policy from the control loop's conclusions. A rule
// whose (user, site) pair also has an observation ad still gets one: the
// observation ad carries the traffic, this one the rule and its limit.
func (s *Service) buildStaticLimitAds() []map[string]any {
	var installed []installedLimit
	if s.limitMgr != nil {
		installed = s.limitMgr.installedLimits()
	} else {
		for _, r := range s.uninstalledStatic {
			installed = append(installed, installedLimit{
				rule:       r,
				rateCount:  r.RateCount,
				rateWindow: r.Window(),
				expression: r.ClassAdExpression(s.siteAttribute),
				err:        s.limitInitErr,
			})
		}
	}
	if len(installed) == 0 {
		return nil
	}

	now := time.Now()
	ads := make([]map[string]any, 0, len(installed))
	for _, lim := range installed {
		if lim.rule.Origin != ratelimit.OriginStatic {
			continue // the control loop's own limits are reported on the pair ad
		}

		name := s.staticLimitAdName(lim.rule.Name)
		ad := map[string]any{
			"Name":                 name,
			"MyType":               "PelicanLimit",
			"UpdateSequenceNumber": s.getNextSequence(name),
			"DaemonStartTime":      s.startTime.Unix(),
			"ScheddName":           s.advertisedSchedd(),
			"LastHeardFrom":        now.Unix(),

			// What this limit is, and where it came from.
			"Origin":   string(lim.rule.Origin),
			"RuleName": lim.rule.Name,
			"User":     lim.rule.User,
			"Site":     lim.rule.Site,

			// What the schedd is enforcing.
			"StaticRateLimit":   lim.rateCount,
			"StaticRateWindow":  int(lim.rateWindow.Seconds()),
			"StaticLimitActive": lim.active,

			// What it has done.
			"StaticLimitHitCount":    lim.hitCount,
			"StaticLimitJobsSkipped": lim.jobsSkipped,
			"StaticLimitExpression":  lim.expression,
		}
		if lim.uuid != "" {
			ad["StaticLimitUUID"] = lim.uuid
		}
		if lim.err != "" {
			ad["StaticLimitError"] = lim.err
		}
		if lim.grantedLease > 0 {
			ad["StaticLimitLeaseGranted"] = int(lim.grantedLease.Seconds())
		}
		if lim.leaseWarning != "" {
			ad["StaticLimitLeaseWarning"] = lim.leaseWarning
		}
		if w := s.siteWarnings[lim.rule.Name]; w != "" {
			ad["StaticLimitWarning"] = w
		}
		if sig := siteSignature(s.siteAttribute, lim.rule); sig != "" {
			ad["StaticLimitSiteChecked"] = s.siteChecked[lim.rule.Name] == sig
		}
		if !lim.lastHit.IsZero() {
			ad["StaticLimitLastHit"] = lim.lastHit.Unix()
		}
		if len(lim.rule.Sources) > 0 {
			ad["RuleSources"] = strings.Join(lim.rule.Sources, ",")
		}
		if lim.rule.Expression != "" {
			ad["RuleExpression"] = lim.rule.Expression
		}
		if lim.rule.Note != "" {
			ad["RuleNote"] = lim.rule.Note
		}
		if !lim.rule.ExpiresAt.IsZero() {
			ad["RuleExpiresAt"] = lim.rule.ExpiresAt.Unix()
		}
		ads = append(ads, ad)
	}
	return ads
}

// staticLimitAdName names a static rule's ad. Keyed by rule name rather than by
// (user, site), because a static rule need not have both -- or either.
func (s *Service) staticLimitAdName(rule string) string {
	schedd := sanitizeLabel(s.advertisedSchedd())
	if schedd == "" {
		schedd = "unknown"
	}
	return fmt.Sprintf("%s_limit_static_%s", schedd, sanitizeLabel(rule))
}
